# -*- coding: utf-8 -*-
"""
Alertas do ponto: o que a gestão precisa ver sem ter de procurar.

TUDO AQUI É REGRA ESCRITA E TESTADA, nunca palpite. Pedido do dono: "usar o
sistema de inteligência para gerar alerta que facilite a gestão". A
inteligência que entra é de dois tipos:

  · regra da CLT e do processo, sobre o cálculo do dia (falta, intervalo curto,
    extra acima de 2 h, interjornada, pedido parado…);
  · PADRÃO no histórico, que olho humano não pega numa lista de 400 pessoas:
    a pessoa que atrasa toda segunda, faltas seguidas, quem bate fora da cerca
    dia após dia, a mesma pessoa em dois lugares longe em poucos minutos.

A IA de texto NÃO decide alerta e não calcula número: um número errado com cara
de certo é pior que nenhum (CLAUDE.md). Ela entra na leitura do atestado.

Cada alerta tem uma `chave` (ex.: FALTA:123:2026-10-02): gerar de novo não
duplica. Alerta de dia que deixou de ser verdade (a falta virou atestado
aprovado) é RESOLVIDO sozinho na próxima rodada.
"""
from __future__ import annotations

import datetime as dt
import logging
from collections import Counter
from typing import Optional

from sqlalchemy.engine import Connection

from .. import db, horario
from . import banco, cadastros, escalas, espelho, geo

logger = logging.getLogger("ponto.alertas")

GRAVIDADE = {
    "FALTA": "ATENCAO", "FALTA_PARCIAL": "ATENCAO", "BATIDA_FALTANDO": "ATENCAO",
    "COMPENSACAO_NAO_CUMPRIDA": "ATENCAO", "COMPENSACAO_INCOMPLETA": "ATENCAO", "TRABALHOU_NA_FOLGA": "ATENCAO", "ATRASO": "INFO",
    # a redução do aviso prévio (31/12/2026, aviso_previo.py)
    "AVISO_SEM_OPCAO": "ATENCAO", "AVISO_TRABALHOU_NA_REDUCAO": "ATENCAO", "AVISO_FOLGA_NA_REDUCAO": "ATENCAO",
    "AVISO_SEM_A_REDUCAO": "INFO",
    "SAIDA_ANTECIPADA": "INFO", "EXTRA_ACIMA_DE_2H": "ATENCAO", "INTERVALO_CURTO": "ATENCAO",
    "INTERJORNADA_CURTA": "ATENCAO", "TRABALHO_EM_DESCANSO": "INFO", "FORA_DO_CICLO": "ATENCAO", "BATIDA_NO_MEIO_DO_TURNO": "ATENCAO", "TRABALHO_EM_FERIADO": "INFO",
    "BATIDA_EM_DIA_ABONADO": "ATENCAO", "SEM_ESCALA": "INFO", "BATIDA_REPETIDA": "INFO", "BATIDA_A_MAIS": "INFO",
    "FALTAS_SEGUIDAS": "URGENTE", "ATRASO_RECORRENTE": "ATENCAO",
    "FORA_DA_CERCA_REPETIDO": "ATENCAO", "DOIS_LUGARES": "URGENTE",
    "PEDIDO_PARADO": "ATENCAO", "BATIDA_EM_ANALISE_PARADA": "ATENCAO",
    "APARELHO_PENDENTE": "INFO", "APARELHO_VENCENDO": "ATENCAO", "BANCO_VENCENDO": "ATENCAO", "BANCO_NEGATIVO": "ATENCAO",
    "BANCO_SEM_ACORDO": "ATENCAO", "BANCO_VENCIDO_PAGO": "INFO", "BANCO_NA_RESCISAO": "URGENTE",
    # Sinais de fraude e de foto (migração 003)
    "SEM_FOTO": "ATENCAO", "FOTO_ESCURA": "ATENCAO", "FOTO_REPETIDA": "URGENTE", "CAMERA_TRAVADA": "ATENCAO",
    "SEQUENCIA_RAPIDA": "ATENCAO", "ROSTO_NAO_CONFERE": "URGENTE", "QR_ANTIGO_USADO": "ATENCAO", "TENTATIVAS_DE_CPF": "ATENCAO",
    "MOSAICO_PENDENTE": "ATENCAO", "BATIDA_RECUSADA_FORA_DA_OBRA": "ATENCAO", "BATIDA_RECUSADA_APARELHO": "ATENCAO",
    "ASSINATURA_PENDENTE": "ATENCAO", "TERMO_PENDENTE": "ATENCAO", "RONDA_SEM_FOTO": "ATENCAO",
}
ROTULO = {
    "FALTA": "Falta sem justificativa", "FALTA_PARCIAL": "Falta parcial", "BATIDA_FALTANDO": "Batida faltando",
    "COMPENSACAO_NAO_CUMPRIDA": "Compensação não cumprida — virou falta",
    "COMPENSACAO_INCOMPLETA": "Compensação incompleta — faltou parte das horas da folga",
    "TRABALHOU_NA_FOLGA": "Trabalhou no dia da folga compensatória",
    "AVISO_SEM_OPCAO": "Redução do aviso sem opção marcada — considerado 7 dias; confira no aviso assinado",
    "AVISO_TRABALHOU_NA_REDUCAO": "Bateu ponto num dos 7 dias da redução do aviso",
    "AVISO_FOLGA_NA_REDUCAO": "Folga compensatória dentro dos 7 dias da redução do aviso — o DP decide as horas",
    "AVISO_SEM_A_REDUCAO": "Jornada cheia no aviso com redução de 2 h — a redução não foi dada",
    "ATRASO": "Atraso", "SAIDA_ANTECIPADA": "Saída antecipada",
    "EXTRA_ACIMA_DE_2H": "Extra acima de 2 h", "INTERVALO_CURTO": "Intervalo curto",
    "INTERJORNADA_CURTA": "Menos de 11 h de descanso", "TRABALHO_EM_DESCANSO": "Trabalho em dia de descanso",
    "FORA_DO_CICLO": "Noite fora do ciclo 12x36 — troca de plantão ou extra? O DP decide",
    "BATIDA_NO_MEIO_DO_TURNO": "Batida no meio do turno da noite — não contou como saída",
    "TRABALHO_EM_FERIADO": "Trabalho em feriado", "BATIDA_EM_DIA_ABONADO": "Bateu ponto em dia abonado",
    "SEM_ESCALA": "Sem escala cadastrada", "FALTAS_SEGUIDAS": "Faltas seguidas",
    "BATIDA_REPETIDA": "Batida repetida (menos de 10 min da anterior — contada uma vez)",
    "BATIDA_A_MAIS": "Batida a mais (uma além das previstas — desconsiderada)",
    "ATRASO_RECORRENTE": "Atraso que se repete", "FORA_DA_CERCA_REPETIDO": "Fora da cerca várias vezes",
    "DOIS_LUGARES": "Dois lugares ao mesmo tempo", "PEDIDO_PARADO": "Pedido esperando decisão",
    "BATIDA_EM_ANALISE_PARADA": "Batida em análise esperando", "APARELHO_PENDENTE": "Aparelho esperando aprovação",
    "APARELHO_VENCENDO": "Aparelho com a liberação vencendo",
    "BANCO_VENCENDO": "Banco de horas vencendo", "BANCO_NEGATIVO": "Banco de horas negativo",
    "BANCO_SEM_ACORDO": "Banco de horas sem o acordo assinado",
    "BANCO_NA_RESCISAO": "Vai sair com saldo no banco de horas (acertar na rescisão)",
    "BANCO_VENCIDO_PAGO": "Crédito do banco vencido — vai para a folha como hora extra",
    "SEM_FOTO": "Batida sem foto", "FOTO_ESCURA": "Foto escura ou sem rosto",
    "FOTO_REPETIDA": "A mesma foto em batidas diferentes",
    "CAMERA_TRAVADA": "Câmera do aparelho travada (a mesma imagem para pessoas diferentes)",
    "SEQUENCIA_RAPIDA": "Muitas pessoas em sequência rápida no mesmo aparelho",
    "ROSTO_NAO_CONFERE": "Rosto não confere com a foto cadastral",
    "QR_ANTIGO_USADO": "QR Code antigo usado", "TENTATIVAS_DE_CPF": "CPFs errados em sequência no tablet",
    "MOSAICO_PENDENTE": "Mosaico de fotos sem conferência",
    "BATIDA_RECUSADA_FORA_DA_OBRA": "Tentou bater fora da área da obra",
    "BATIDA_RECUSADA_APARELHO": "Tentou bater por celular não liberado",
    "ASSINATURA_PENDENTE": "Folhas de ponto sem assinatura",
    "TERMO_PENDENTE": "Termo do ponto sem assinatura",
    "RONDA_SEM_FOTO": "Ronda registrada sem foto (o celular não conseguiu)",
}
# Os que nascem do cálculo de UM dia — podem ser resolvidos sozinhos.
DO_DIA = {"FALTA", "FALTA_PARCIAL", "BATIDA_FALTANDO", "COMPENSACAO_NAO_CUMPRIDA", "COMPENSACAO_INCOMPLETA", "TRABALHOU_NA_FOLGA", "ATRASO", "SAIDA_ANTECIPADA", "EXTRA_ACIMA_DE_2H",
          "INTERVALO_CURTO", "INTERJORNADA_CURTA", "TRABALHO_EM_DESCANSO", "TRABALHO_EM_FERIADO", "FORA_DO_CICLO", "BATIDA_NO_MEIO_DO_TURNO",
          "BATIDA_EM_DIA_ABONADO", "BATIDA_REPETIDA", "BATIDA_A_MAIS",
          "AVISO_SEM_OPCAO", "AVISO_TRABALHOU_NA_REDUCAO", "AVISO_FOLGA_NA_REDUCAO", "AVISO_SEM_A_REDUCAO"}

JANELA_DIAS = 7            # alertas de dia: só a última semana (sem enxurrada de histórico)
JANELA_PADRAO = 28         # padrões: as últimas 4 semanas
FALTAS_SEGUIDAS_MIN = 3
ATRASOS_MESMO_DIA_MIN = 3
FORA_DA_CERCA_MIN = 3
DOIS_LUGARES_KM = 2.0
DOIS_LUGARES_MIN = 30
PARADO_DIAS = 2
BANCO_AVISO_DIAS = 30
BANCO_NEGATIVO_MIN = -600  # −10 h
# Sinais de fraude — calibrar no piloto; são convite a olhar, não prova.
# 15/10/2026: era 10 s, e o teste de carga (500 pessoas, fila no ritmo de verdade,
# ~7 s cada) mandou 80% das batidas legítimas para conferência. No aparelho da
# obra, uma batida leva no MÍNIMO ~5 s (a contagem de 2 s para a foto + 3 s da
# confirmação na tela): abaixo de 4 s, não é fila de gente — é o aplicativo burlado.
# Quem digita o CPF de colega ausente leva o tempo normal e cai na FOTO (rosto,
# foto repetida, mosaico), não na pressa.
SEQUENCIA_SEGUNDOS = 4     # batidas de pessoas DIFERENTES, no mesmo aparelho, com menos que isto
SEQUENCIA_MIN_PESSOAS = 5  # … em fila de pelo menos tantas pessoas
TENTATIVAS_CPF_MIN = 5     # CPFs que não identificam ninguém, no mesmo tablet, no mesmo dia


def _hhmm(minutos: int) -> str:
    sinal = "-" if minutos < 0 else ""
    m = abs(int(minutos))
    return f"{sinal}{m // 60}h{m % 60:02d}"


def _mensagem(codigo: str, nome: str, dia: Optional[str], d: dict | None = None) -> str:
    quando = f" em {dt.date.fromisoformat(dia):%d/%m}" if dia else ""
    extra = ""
    if d:
        if codigo == "ATRASO":
            extra = f" ({d['atraso']} min)"
        elif codigo == "SAIDA_ANTECIPADA":
            extra = f" ({d['saida_antecipada']} min)"
        elif codigo == "EXTRA_ACIMA_DE_2H":
            extra = f" ({_hhmm(d['extra'])} de extra)"
        elif codigo == "INTERVALO_CURTO":
            extra = f" (intervalo de {d.get('intervalo') or 0} min)"
        elif codigo in ("TRABALHO_EM_DESCANSO", "TRABALHO_EM_FERIADO", "FORA_DO_CICLO") and d.get("extra"):
            extra = f" ({_hhmm(d['extra'])} trabalhadas)"
        # O QUE ACONTECEU NO DIA (06/11/2026, o dono: "batida faltando em 5/11, mas não diz qual é a batida"): qual
        # batida faltou, com a hora que a escala previa, e as batidas que a pessoa fez
        faltou = [f["rotulo"].lower() + (f" ({f['sugestao']})" if f.get("sugestao") else "")
                  for f in (d.get("faltando") or [])]
        if faltou and codigo in ("BATIDA_FALTANDO", "FALTA_PARCIAL", "FALTA"):
            extra += " — faltou: " + ", ".join(faltou)
        horas = [b.get("hora", "")[:5] for b in (d.get("batidas") or []) if b.get("hora")]
        if codigo != "FALTA" or horas:
            extra += f" — batidas: {' '.join(horas)}" if horas else " — nenhuma batida"
    return f"{nome}: {ROTULO[codigo].lower()}{quando}{extra}"


def _registrar(conn: Connection, vistos: set, *, chave: str, codigo: str, mensagem: str,
               colaborador_id=None, obra_id=None, data=None) -> None:
    vistos.add(chave)
    db.executar(conn, """
        INSERT INTO ponto.alertas (chave, codigo, gravidade, colaborador_id, obra_id,
                                   data_referencia, mensagem)
        VALUES (:k, :c, :g, :p, :o, :d, :m)
        ON CONFLICT (chave) DO UPDATE SET mensagem = :m,
            data_referencia = COALESCE(:d, ponto.alertas.data_referencia)
    """, k=chave, c=codigo, g=GRAVIDADE[codigo], p=colaborador_id, o=obra_id, d=data, m=mensagem)


# O ALERTA QUE CRESCE (06/11/2026, o dono: "num determinado dia eu tinha 10 faltas (…) no dia seguinte, de novo porque
# eu tenho 11. No outro dia, 12 (…) fica infinito. Basta a última, a mais atual"): faltas seguidas, atraso repetido,
# fora da cerca repetido e banco negativo valem só no mais recente — os anteriores da mesma pessoa saem, ditos.
CRESCEM = ("FALTAS_SEGUIDAS", "FORA_DA_CERCA_REPETIDO", "BANCO_NEGATIVO")


def _um_por_pessoa(conn: Connection) -> None:
    """Os repetidos que já estavam abertos (de antes desta regra, ou da pessoa cuja sequência já terminou): por pessoa e
    tipo, fica aberto só o mais recente."""
    db.executar(conn, """
        UPDATE ponto.alertas a SET situacao = 'RESOLVIDO', tratado_em = now(),
               tratado_por = 'o próprio sistema (trocado pelo alerta mais recente)'
         WHERE a.situacao = 'ABERTO' AND a.codigo = ANY(:cods) AND a.colaborador_id IS NOT NULL
           AND EXISTS (SELECT 1 FROM ponto.alertas b
                        WHERE b.situacao = 'ABERTO' AND b.codigo = a.codigo AND b.colaborador_id = a.colaborador_id
                          AND (b.data_referencia, b.id) > (a.data_referencia, a.id))""", cods=list(CRESCEM))


def _so_o_mais_recente(conn: Connection, *, codigo: str, prefixo: str, chave_atual: str) -> None:
    db.executar(conn, """
        UPDATE ponto.alertas SET situacao = 'RESOLVIDO', tratado_em = now(),
               tratado_por = 'o próprio sistema (trocado pelo alerta mais recente)'
         WHERE codigo = :c AND situacao = 'ABERTO' AND chave LIKE :p AND chave <> :k
    """, c=codigo, p=prefixo.replace("%", "") + "%", k=chave_atual)


def gerar(conn: Connection, *, ate: Optional[dt.date] = None,
          colaborador_ids: Optional[list[int]] = None) -> dict:
    """Uma rodada completa. `ate` padrão = ontem (o dia de hoje ainda não fechou)."""
    ate = ate or (horario.hoje() - dt.timedelta(days=1))
    inicio_dia = ate - dt.timedelta(days=JANELA_DIAS - 1)
    inicio_padrao = ate - dt.timedelta(days=JANELA_PADRAO - 1)
    pessoas = cadastros.listar_colaboradores(conn, so_ativos=True)
    if colaborador_ids is not None:
        pessoas = [p for p in pessoas if p["id"] in set(colaborador_ids)]
    vistos: set[str] = set()
    contagem: Counter = Counter()

    for p in pessoas:
        esp = espelho.montar(conn, p["id"], inicio_padrao, ate, hoje=ate + dt.timedelta(days=1))
        dias = esp["dias"]
        if any(d["situacao"] == "SEM_ESCALA" for d in dias[-JANELA_DIAS:]):
            _registrar(conn, vistos, chave=f"SEM_ESCALA:{p['id']}", codigo="SEM_ESCALA",
                       mensagem=f"{p['nome']}: sem escala cadastrada — o espelho não julga falta "
                                "nem atraso até alguém cadastrar", colaborador_id=p["id"],
                       obra_id=p.get("obra_id"))
            contagem["SEM_ESCALA"] += 1
        for d in dias:
            if d["data"] < inicio_dia.isoformat():
                continue
            for codigo in d["alertas"]:
                if codigo not in DO_DIA:
                    continue
                _registrar(conn, vistos, chave=f"{codigo}:{p['id']}:{d['data']}", codigo=codigo,
                           mensagem=_mensagem(codigo, p["nome"], d["data"], d),
                           colaborador_id=p["id"], obra_id=p.get("obra_id"), data=d["data"])
                contagem[codigo] += 1

        # --- padrões -----------------------------------------------------
        seguidas, maior, fim_maior, comeco, comeco_maior = 0, 0, None, None, None
        for d in dias:
            if d["falta"]:
                seguidas += 1
                comeco = comeco or d["data"]
                if seguidas > maior:
                    maior, fim_maior, comeco_maior = seguidas, d["data"], comeco
            elif d["previsto"]:
                seguidas, comeco = 0, None
        if maior >= FALTAS_SEGUIDAS_MIN:
            # a chave é o PRIMEIRO dia da sequência: a mesma sequência crescendo atualiza o mesmo alerta. Na falta longa,
            # a janela de 4 semanas anda e o "primeiro dia" visto anda junto — então, se a pessoa já tem um alerta
            # aberto cuja sequência encosta nesta (o último dia dele cai dentro dela), é ESSE que se atualiza.
            chave = f"FALTAS_SEGUIDAS:{p['id']}:{comeco_maior}"
            ja_aberto = db.um(conn, """SELECT chave FROM ponto.alertas
                                        WHERE codigo = 'FALTAS_SEGUIDAS' AND situacao = 'ABERTO' AND chave LIKE :pre
                                          AND data_referencia >= CAST(:ini AS date) - 1
                                        ORDER BY data_referencia DESC LIMIT 1""",
                              pre=f"FALTAS_SEGUIDAS:{p['id']}:%", ini=comeco_maior)
            if ja_aberto:
                chave = ja_aberto["chave"]
            _so_o_mais_recente(conn, codigo="FALTAS_SEGUIDAS", prefixo=f"FALTAS_SEGUIDAS:{p['id']}:", chave_atual=chave)
            _registrar(conn, vistos, chave=chave,
                       codigo="FALTAS_SEGUIDAS",
                       mensagem=f"{p['nome']}: {maior} faltas seguidas até {dt.date.fromisoformat(fim_maior):%d/%m} "
                                "— confirmar se a pessoa ainda trabalha na obra",
                       colaborador_id=p["id"], obra_id=p.get("obra_id"), data=fim_maior)
            contagem["FALTAS_SEGUIDAS"] += 1
        atrasos = Counter(dt.date.fromisoformat(d["data"]).weekday()
                          for d in dias if "ATRASO" in d["alertas"])
        for dia_semana, n in atrasos.items():
            if n >= ATRASOS_MESMO_DIA_MIN:
                _so_o_mais_recente(conn, codigo="ATRASO_RECORRENTE", prefixo=f"ATRASO_RECORRENTE:{p['id']}:{dia_semana}:",
                                   chave_atual=f"ATRASO_RECORRENTE:{p['id']}:{dia_semana}:{ate:%Y-%W}")
                _registrar(conn, vistos, chave=f"ATRASO_RECORRENTE:{p['id']}:{dia_semana}:{ate:%Y-%W}",
                           codigo="ATRASO_RECORRENTE",
                           mensagem=f"{p['nome']}: atrasou em {n} {escalas.DIAS[dia_semana]}s "
                                    "das últimas 4 semanas",
                           colaborador_id=p["id"], obra_id=p.get("obra_id"), data=ate)
                contagem["ATRASO_RECORRENTE"] += 1
        fora = sorted({d["data"] for d in dias for b in d["batidas"] if b["fora_da_cerca"]})
        if len(fora) >= FORA_DA_CERCA_MIN:
            _so_o_mais_recente(conn, codigo="FORA_DA_CERCA_REPETIDO", prefixo=f"FORA_DA_CERCA_REPETIDO:{p['id']}:",
                               chave_atual=f"FORA_DA_CERCA_REPETIDO:{p['id']}:{ate:%Y-%W}")
            _registrar(conn, vistos, chave=f"FORA_DA_CERCA_REPETIDO:{p['id']}:{ate:%Y-%W}",
                       codigo="FORA_DA_CERCA_REPETIDO",
                       mensagem=f"{p['nome']}: bateu fora da cerca em {len(fora)} dias das "
                                "últimas 4 semanas — conferir a cerca da obra ou o aparelho",
                       colaborador_id=p["id"], obra_id=p.get("obra_id"), data=ate)
            contagem["FORA_DA_CERCA_REPETIDO"] += 1

        if p.get("regime_banco") in ("BANCO_6_MESES", "BANCO_12_MESES"):
            # O ACORDO PENDENTE (30/11/2026, o dono: "cobre ele, mas não deixe obrigatório"): um alerta por pessoa,
            # até o acordo ser anexado em Pessoas › Banco de horas
            if banco.acordo_pendente(p):
                _registrar(conn, vistos, chave=f"BANCO_SEM_ACORDO:{p['id']}", codigo="BANCO_SEM_ACORDO",
                           mensagem=f"{p['nome']}: tem banco de horas ({banco.ROTULOS[p['regime_banco']].lower()}) "
                                    "sem o acordo assinado anexado — anexe em Pessoas › Banco de horas",
                           colaborador_id=p["id"], obra_id=p.get("obra_id"), data=ate)
                contagem["BANCO_SEM_ACORDO"] += 1
            # O CRÉDITO VENCIDO É PAGO (30/11/2026): vira um PAGAMENTO no banco, e o fechamento leva à folha
            try:
                with conn.begin_nested():
                    pagos = banco.pagar_vencidos(conn, p["id"])
            except Exception:  # noqa: BLE001 — o mês fechado ou o banco mal configurado não derruba a rodada
                logger.warning("Ponto: o crédito vencido de %s não foi pago", p["id"], exc_info=True)
                pagos = []
            for l in pagos:
                _registrar(conn, vistos, chave=f"BANCO_VENCIDO_PAGO:{p['id']}:{l['id']}", codigo="BANCO_VENCIDO_PAGO",
                           mensagem=f"{p['nome']}: {_hhmm(-int(l['minutos']))} do banco venceram sem ser usados e vão "
                                    f"para a folha como hora extra ({l['descricao']})",
                           colaborador_id=p["id"], obra_id=p.get("obra_id"), data=l["data"])
                contagem["BANCO_VENCIDO_PAGO"] += 1
            try:
                b = banco.saldo(conn, p["id"], ate=ate)
            except Exception:  # noqa: BLE001 — banco mal configurado não derruba a rodada
                logger.warning("Ponto: banco de %s não calculou", p["id"], exc_info=True)
                b = None
            if b:
                for v in b["vencimentos"]:
                    vence = dt.date.fromisoformat(v["vence_em"])
                    if (vence - ate).days <= BANCO_AVISO_DIAS:
                        _registrar(conn, vistos, chave=f"BANCO_VENCENDO:{p['id']}:{v['mes']}",
                                   codigo="BANCO_VENCENDO",
                                   mensagem=f"{p['nome']}: {_hhmm(v['minutos'])} do banco de "
                                            f"{v['mes']} vencem em {vence:%d/%m/%Y}",
                                   colaborador_id=p["id"], obra_id=p.get("obra_id"), data=vence)
                        contagem["BANCO_VENCENDO"] += 1
                # QUEM VAI SAIR COM SALDO (30/11/2026): o banco se acerta na rescisão — o positivo é pago como hora
                # extra; o negativo, descontado se o acordo permitir
                if p.get("demissao") and b["saldo"]:
                    saida = p["demissao"] if isinstance(p["demissao"], dt.date) else dt.date.fromisoformat(str(p["demissao"])[:10])
                    _registrar(conn, vistos, chave=f"BANCO_NA_RESCISAO:{p['id']}", codigo="BANCO_NA_RESCISAO",
                               mensagem=f"{p['nome']}: sai em {saida:%d/%m/%Y} com {_hhmm(abs(b['saldo']))} "
                                        + ("a favor no banco de horas — pagar na rescisão como hora extra"
                                           if b["saldo"] > 0 else
                                           "devendo no banco de horas — descontar na rescisão, se o acordo permitir"),
                               colaborador_id=p["id"], obra_id=p.get("obra_id"), data=ate)
                    contagem["BANCO_NA_RESCISAO"] += 1
                if b["saldo"] <= BANCO_NEGATIVO_MIN:
                    _so_o_mais_recente(conn, codigo="BANCO_NEGATIVO", prefixo=f"BANCO_NEGATIVO:{p['id']}:",
                                       chave_atual=f"BANCO_NEGATIVO:{p['id']}:{ate:%Y-%m}")
                    _registrar(conn, vistos, chave=f"BANCO_NEGATIVO:{p['id']}:{ate:%Y-%m}",
                               codigo="BANCO_NEGATIVO",
                               mensagem=f"{p['nome']}: banco de horas em {_hhmm(b['saldo'])}",
                               colaborador_id=p["id"], obra_id=p.get("obra_id"), data=ate)
                    contagem["BANCO_NEGATIVO"] += 1

    _um_por_pessoa(conn)
    contagem.update(_assinaturas_pendentes(conn, vistos, ate))
    contagem.update(_termos_pendentes(conn, vistos, ate))
    contagem.update(_dois_lugares(conn, vistos, inicio_dia, ate))
    contagem.update(_parados(conn, vistos))
    if db.tem_003(conn):
        contagem.update(sinais_de_fraude(conn, vistos, inicio_dia, ate,
                                         colaborador_ids=colaborador_ids))

    # O que era alerta de dia na janela e não apareceu de novo deixou de ser verdade.
    abertos = db.todos(conn, """
        SELECT id, chave, codigo FROM ponto.alertas
         WHERE situacao = 'ABERTO' AND data_referencia BETWEEN :i AND :f
    """, i=inicio_dia, f=ate)
    resolvidos = 0
    for a in abertos:
        if a["codigo"] in DO_DIA and a["chave"] not in vistos:
            if colaborador_ids is not None and int(a["chave"].split(":")[1]) not in colaborador_ids:
                continue
            db.executar(conn, "UPDATE ponto.alertas SET situacao = 'RESOLVIDO', tratado_por = "
                              "'o próprio sistema (deixou de valer)', tratado_em = now() WHERE id = :id",
                        id=a["id"])
            resolvidos += 1
    logger.info("Ponto: rodada de alertas até %s — %d pessoas, %d alertas, %d resolvidos sozinhos",
                ate, len(pessoas), sum(contagem.values()), resolvidos)
    return {"ate": ate.isoformat(), "pessoas": len(pessoas), "alertas": dict(contagem),
            "resolvidos_sozinhos": resolvidos}


# A PENDÊNCIA DA ASSINATURA DA FOLHA (06/11/2026, o dono: "colocar dentro da rotina, numa espécie de pendência para
# os operadores de ponto"): do dia 10 do mês seguinte em diante, uma linha por obra com quantas folhas do mês fechado
# faltam assinar e o prazo (dia 20). Some quando todas da obra estão assinadas ou recusadas.
AVISAR_ASSINATURA_DESDE_DIA = 10


def _assinaturas_pendentes(conn: Connection, vistos: set, ate: dt.date) -> Counter:
    from . import assinaturas, competencias
    contagem: Counter = Counter()
    if not assinaturas.disponivel(conn):
        return contagem
    hoje = ate + dt.timedelta(days=1)
    comp = (hoje.replace(day=1) - dt.timedelta(days=1)).replace(day=1)
    if hoje.day < AVISAR_ASSINATURA_DESDE_DIA or not competencias.esta_fechada(conn, comp):
        return contagem
    prazo = assinaturas.prazo(comp)
    linhas = db.todos(conn, """
        WITH quem AS (
            SELECT DISTINCT ON (m.colaborador_id) m.colaborador_id, m.obra_id
              FROM ponto.marcacoes m
             WHERE m.data_referencia BETWEEN :i AND :f AND m.status <> 'REJEITADA'
             GROUP BY m.colaborador_id, m.obra_id
             ORDER BY m.colaborador_id, count(*) DESC)
        SELECT q.obra_id, o.codigo, o.nome, count(*) AS faltam
          FROM quem q JOIN public.obras o ON o.id = q.obra_id
         WHERE NOT EXISTS (SELECT 1 FROM ponto.espelho_assinaturas a WHERE a.colaborador_id = q.colaborador_id
                             AND a.competencia = :i AND a.situacao <> 'SUBSTITUIDA')
         GROUP BY q.obra_id, o.codigo, o.nome""", i=comp, f=competencias.ultimo_dia(comp))
    for l in linhas:
        dias = (prazo - hoje).days
        quando = (f"prazo até {prazo:%d/%m} (faltam {dias} dia(s))" if dias >= 0
                  else f"PRAZO VENCIDO em {prazo:%d/%m}")
        _registrar(conn, vistos, chave=f"ASSINATURA_PENDENTE:{l['obra_id']}:{comp.isoformat()}", codigo="ASSINATURA_PENDENTE",
                   mensagem=f"Obra {l['codigo']}: {l['faltam']} folha(s) de ponto de {comp:%m/%Y} sem assinatura — {quando}. "
                            "No aplicativo: “Assinaturas da folha”.",
                   obra_id=l["obra_id"], data=prazo)
        contagem["ASSINATURA_PENDENTE"] += 1
    # a obra que terminou de assinar: o alerta sai sozinho
    for a in db.todos(conn, """SELECT id, chave FROM ponto.alertas WHERE codigo = 'ASSINATURA_PENDENTE' AND situacao = 'ABERTO'
                                AND chave LIKE :c""", c=f"ASSINATURA_PENDENTE:%:{comp.isoformat()}"):
        if a["chave"] not in vistos:
            db.executar(conn, "UPDATE ponto.alertas SET situacao = 'RESOLVIDO', tratado_em = now(), "
                              "tratado_por = 'o próprio sistema (todas as folhas assinadas)' WHERE id = :i", i=a["id"])
    return contagem


# O TERMO DO PONTO SEM ASSINATURA (07/11/2026, o dono: "toda vida que entrar tem que gerar alguma pendência (…) o
# próprio DP também tem que visualizar isso dentro dos alertas"): uma linha por obra do cadastro, com quantos e quem
# faltam. Quem é admitido entra sozinho; o alerta some quando todos da obra assinaram ou recusaram.
NOMES_NO_ALERTA_DO_TERMO = 8


def _termos_pendentes(conn: Connection, vistos: set, ate: dt.date) -> Counter:
    from . import termo
    contagem: Counter = Counter()
    if not termo.disponivel(conn):
        return contagem
    por_obra: dict = {}
    for p in termo.pendentes(conn):
        por_obra.setdefault(p["obra_id"], []).append(p["nome"])
    obras = {int(o["id"]): o for o in db.todos(conn, "SELECT id, codigo FROM public.obras WHERE id = ANY(:ids)",
                                                ids=[int(i) for i in por_obra if i is not None])} if por_obra else {}
    for obra_id, nomes in por_obra.items():
        o = obras.get(int(obra_id)) if obra_id is not None else None
        quem = ", ".join(n.split(" ")[0] + (" " + n.split(" ")[-1] if " " in n else "")
                         for n in sorted(nomes)[:NOMES_NO_ALERTA_DO_TERMO])
        if len(nomes) > NOMES_NO_ALERTA_DO_TERMO:
            quem += f" e mais {len(nomes) - NOMES_NO_ALERTA_DO_TERMO}"
        onde = f"Obra {o['codigo']}" if o else "Sem obra no cadastro"
        _registrar(conn, vistos, chave=f"TERMO_PENDENTE:{obra_id or 0}", codigo="TERMO_PENDENTE",
                   mensagem=f"{onde}: {len(nomes)} pessoa(s) sem o termo do ponto assinado — {quem}. "
                            "A pessoa assina no aplicativo, ou o operador da obra mostra em “Termo do ponto”.",
                   obra_id=(o or {}).get("id"), data=ate)
        contagem["TERMO_PENDENTE"] += 1
    # a obra em que todos assinaram: o alerta sai sozinho
    for a in db.todos(conn, "SELECT id, chave FROM ponto.alertas WHERE codigo = 'TERMO_PENDENTE' AND situacao = 'ABERTO'"):
        if a["chave"] not in vistos:
            db.executar(conn, "UPDATE ponto.alertas SET situacao = 'RESOLVIDO', tratado_em = now(), "
                              "tratado_por = 'o próprio sistema (todos assinaram o termo)' WHERE id = :i", i=a["id"])
    return contagem


def _dois_lugares(conn: Connection, vistos: set, inicio: dt.date, fim: dt.date) -> Counter:
    linhas = db.todos(conn, """
        SELECT m.id, m.colaborador_id, m.obra_id, m.timestamp_servidor, m.latitude, m.longitude,
               m.data_referencia, c.nome
          FROM ponto.marcacoes m JOIN public.colaboradores c ON c.id = m.colaborador_id
         WHERE m.data_referencia BETWEEN :i AND :f AND m.latitude IS NOT NULL
           AND m.status <> 'REJEITADA'
         ORDER BY m.colaborador_id, m.timestamp_servidor
    """, i=inicio, f=fim)
    contagem: Counter = Counter()
    for a, b in zip(linhas, linhas[1:]):
        if a["colaborador_id"] != b["colaborador_id"]:
            continue
        minutos = (b["timestamp_servidor"] - a["timestamp_servidor"]).total_seconds() / 60
        if minutos > DOIS_LUGARES_MIN:
            continue
        km = geo.distancia_metros(a["latitude"], a["longitude"], b["latitude"], b["longitude"]) / 1000
        if km >= DOIS_LUGARES_KM:
            _registrar(conn, vistos, chave=f"DOIS_LUGARES:{a['id']}:{b['id']}", codigo="DOIS_LUGARES",
                       mensagem=f"{a['nome']}: duas batidas a {km:.1f} km uma da outra em "
                                f"{minutos:.0f} min ({horario.para_local(a['timestamp_servidor']):%d/%m %H:%M}) "
                                "— possível batida por outra pessoa",
                       colaborador_id=a["colaborador_id"], obra_id=b["obra_id"],
                       data=b["data_referencia"])
            contagem["DOIS_LUGARES"] += 1
    return contagem


def _parados(conn: Connection, vistos: set) -> Counter:
    contagem: Counter = Counter()
    limite = horario.agora() - dt.timedelta(days=PARADO_DIAS)
    from .espelho import ROTULO_TIPO
    for o in db.todos(conn, """
        SELECT oc.id, oc.tipo, oc.colaborador_id, oc.criado_em, c.nome, c.obra_id
          FROM ponto.ocorrencias oc JOIN public.colaboradores c ON c.id = oc.colaborador_id
         WHERE oc.status IN ('AGUARDANDO_SUPERVISOR', 'AGUARDANDO_DP') AND oc.criado_em < :l
    """, l=limite):
        dias = (horario.agora() - o["criado_em"]).days
        _registrar(conn, vistos, chave=f"PEDIDO_PARADO:{o['id']}", codigo="PEDIDO_PARADO",
                   mensagem=f"{o['nome']}: pedido de {ROTULO_TIPO[o['tipo']].lower()} (nº {o['id']}) "
                            f"esperando decisão há {dias} dias",
                   colaborador_id=o["colaborador_id"], obra_id=o["obra_id"])
        contagem["PEDIDO_PARADO"] += 1
    for m in db.todos(conn, """
        SELECT m.id, m.nsr, m.colaborador_id, m.obra_id, m.data_referencia, c.nome
          FROM ponto.marcacoes m JOIN public.colaboradores c ON c.id = m.colaborador_id
         WHERE m.status = 'EM_ANALISE' AND m.criado_em < :l
    """, l=limite):
        _registrar(conn, vistos, chave=f"BATIDA_EM_ANALISE_PARADA:{m['id']}",
                   codigo="BATIDA_EM_ANALISE_PARADA",
                   mensagem=f"{m['nome']}: batida de {m['data_referencia']:%d/%m} (NSR {m['nsr']}) "
                            "em análise há mais de 2 dias",
                   colaborador_id=m["colaborador_id"], obra_id=m["obra_id"],
                   data=m["data_referencia"])
        contagem["BATIDA_EM_ANALISE_PARADA"] += 1
    for d in db.todos(conn, "SELECT id, descricao FROM ponto.dispositivos WHERE status = 'PENDENTE'"):
        _registrar(conn, vistos, chave=f"APARELHO_PENDENTE:{d['id']}", codigo="APARELHO_PENDENTE",
                   mensagem=f"Aparelho “{d['descricao'] or 'sem nome'}” esperando aprovação")
        contagem["APARELHO_PENDENTE"] += 1
    # Todo aparelho vence (06/10/2026): o RH vê "vai parar de bater em X dias"
    # e decide renovar ou desativar — um alerta por prazo de cada aparelho.
    from . import dispositivos
    for a in dispositivos.aparelhos_a_rever(conn):
        if not a["valido_ate"]:
            continue
        venc = dt.date.fromisoformat(a["valido_ate"])
        if venc > horario.hoje() + dt.timedelta(days=dispositivos.dias_de_aviso(a["perfil"])):
            continue
        dono = f" de {a['dono']}" if a["dono"] else ""
        _registrar(conn, vistos, chave=f"APARELHO_VENCENDO:{a['id']}:{a['valido_ate']}", codigo="APARELHO_VENCENDO",
                   mensagem=(f"Aparelho “{a['descricao']}”{dono} (código {a['codigo']}): "
                             + ("a liberação venceu" if venc < horario.hoje() else "a liberação vence")
                             + f" em {venc:%d/%m/%Y} — renove ou desative em Validações"))
        contagem["APARELHO_VENCENDO"] += 1
    return contagem


# ---------------------------------------------------------------------------
# Sinais de fraude e de foto (03/10/2026). Pedido do dono: "tudo que for coisas
# estranhas (…) batidas muito rápidas (…) se alguém não está tirando foto, a
# gente vai ter que fazer essa crítica e de repente até comunicar a pessoa".
# ---------------------------------------------------------------------------
def sequencias_rapidas(batidas: list[dict], *, segundos: int = SEQUENCIA_SEGUNDOS,
                       minimo: int = SEQUENCIA_MIN_PESSOAS) -> list[list[dict]]:
    """PURA. `batidas` de UM aparelho, em ordem de hora. Devolve as filas em que
    pessoas diferentes bateram uma atrás da outra com menos de `segundos` entre
    cada, com pelo menos `minimo` pessoas. Uma fila de verdade, com a câmera
    reconhecendo e fotografando, leva mais que isso por pessoa."""
    filas, atual = [], []
    for b in batidas:
        if atual and (b["colaborador_id"] == atual[-1]["colaborador_id"]
                      or (b["timestamp_servidor"] - atual[-1]["timestamp_servidor"]).total_seconds() > segundos):
            if len({x["colaborador_id"] for x in atual}) >= minimo:
                filas.append(atual)
            atual = []
        atual.append(b)
    if len({x["colaborador_id"] for x in atual}) >= minimo:
        filas.append(atual)
    return filas


def fotos_repetidas(fotos_: list[dict], limiar: int = 3) -> list[tuple[dict, dict]]:
    """PURA. Pares de fotos (de batidas diferentes) com a mesma impressão —
    a mesma imagem mandada de novo. `fotos_` traz marcacao_id, colaborador_id,
    sha256, dhash e `nova` (se é da janela que está sendo julgada)."""
    from .fotos import distancia_dhash
    pares = []
    for i, a in enumerate(fotos_):
        for b in fotos_[i + 1:]:
            if not (a["nova"] or b["nova"]) or a["marcacao_id"] == b["marcacao_id"]:
                continue
            if a["sha256"] == b["sha256"]:
                pares.append((a, b))
                continue
            d = distancia_dhash(a.get("dhash"), b.get("dhash"))
            if d is not None and d <= limiar:
                pares.append((a, b))
    return pares


def _horas(momentos) -> str:
    return ", ".join(f"{horario.para_local(m):%H:%M}" for m in momentos)


def sinais_de_fraude(conn: Connection, vistos: set, inicio: dt.date, fim: dt.date, *,
                     colaborador_ids: Optional[list[int]] = None) -> Counter:
    from . import envios, mosaico, parametros
    contagem: Counter = Counter()
    filtro, params = "", {"i": inicio, "f": fim}
    if colaborador_ids is not None:
        filtro = " AND m.colaborador_id = ANY(:ids)"
        params["ids"] = list(colaborador_ids) or [0]

    # --- batida sem foto, e o aviso à pessoa ---------------------------------
    avisar = parametros.ler(conn, envios.AVISO_SEM_FOTO, "") == "1"
    import random
    rng = random.Random()
    for r in db.todos(conn, f"""
        SELECT m.colaborador_id, m.data_referencia, min(m.obra_id) AS obra_id, c.nome,
               array_agg(m.timestamp_servidor ORDER BY m.timestamp_servidor) AS horas
          FROM ponto.marcacoes m JOIN public.colaboradores c ON c.id = m.colaborador_id
         WHERE m.data_referencia BETWEEN :i AND :f AND m.origem = 'PWA' AND m.foto_id IS NULL
           AND m.status <> 'REJEITADA' {filtro}
         GROUP BY m.colaborador_id, m.data_referencia, c.nome""", **params):
        d = r["data_referencia"]
        _registrar(conn, vistos, chave=f"SEM_FOTO:{r['colaborador_id']}:{d.isoformat()}",
                   codigo="SEM_FOTO",
                   mensagem=f"{r['nome']}: {len(r['horas'])} batida(s) sem foto em {d:%d/%m} "
                            f"({_horas(r['horas'])})",
                   colaborador_id=r["colaborador_id"], obra_id=r["obra_id"], data=d)
        contagem["SEM_FOTO"] += 1
        telefone = None
        if avisar and d == fim:          # o celular da base em uso (Registro ou ERP)
            pessoa = cadastros.colaborador_por_id(conn, r["colaborador_id"])
            telefone = envios.telefone_valido((pessoa or {}).get("telefone"))
            if not telefone:
                envios.registrar_nao_enviado("ponto.aviso_foto", "sem celular com DDD no cadastro",
                                             cpf=(pessoa or {}).get("cpf") or "",
                                             texto=f"aviso de batida sem foto para {r['nome']} ({d:%d/%m})",
                                             status=envios.SEM_DESTINO)
        if avisar and d == fim and telefone:
            plural = len(r["horas"]) > 1
            texto = (f"BWS Ponto — {r['nome'].split(' ')[0].title()}, no dia {d:%d/%m} "
                     f"{'suas batidas' if plural else 'sua batida'} das {_horas(r['horas'])} "
                     f"{'ficaram' if plural else 'ficou'} sem foto. A foto faz parte do registro "
                     "do ponto: ao bater, deixe a câmera ver o seu rosto. Se a câmera do aparelho "
                     "não funcionou, avise a administração da obra.")
            envios.enfileirar(conn, tipo="AVISO_FOTO",
                              referencia=f"AVISO_FOTO:{r['colaborador_id']}:{d.isoformat()}",
                              telefone=telefone, texto=texto, colaborador_id=r["colaborador_id"],
                              agendado_para=max(envios.sortear_horario(rng, horario.hoje()),
                                                horario.agora()), pedido_por="rotina")

    # --- foto escura ou lisa -------------------------------------------------
    for r in db.todos(conn, f"""
        SELECT m.colaborador_id, m.data_referencia, min(m.obra_id) AS obra_id, c.nome,
               array_agg(m.timestamp_servidor ORDER BY m.timestamp_servidor) AS horas
          FROM ponto.marcacoes m JOIN public.colaboradores c ON c.id = m.colaborador_id
          JOIN ponto.fotos fo ON fo.id = m.foto_id
         WHERE m.data_referencia BETWEEN :i AND :f AND m.status <> 'REJEITADA'
           AND (fo.luminancia < {mosaico.LIMIAR_ESCURA} OR fo.contraste < {mosaico.LIMIAR_LISA}) {filtro}
         GROUP BY m.colaborador_id, m.data_referencia, c.nome""", **params):
        d = r["data_referencia"]
        _registrar(conn, vistos, chave=f"FOTO_ESCURA:{r['colaborador_id']}:{d.isoformat()}",
                   codigo="FOTO_ESCURA",
                   mensagem=f"{r['nome']}: foto escura ou sem rosto visível em {d:%d/%m} "
                            f"({_horas(r['horas'])}) — câmera tampada, ou batida sem a pessoa na frente",
                   colaborador_id=r["colaborador_id"], obra_id=r["obra_id"], data=d)
        contagem["FOTO_ESCURA"] += 1

    # --- a mesma foto de novo --------------------------------------------------
    linhas = db.todos(conn, f"""
        SELECT m.id AS marcacao_id, m.colaborador_id, m.obra_id, m.data_referencia,
               m.timestamp_servidor, m.dispositivo_id, fo.sha256, fo.dhash, c.nome,
               (m.data_referencia >= :i) AS nova
          FROM ponto.marcacoes m JOIN ponto.fotos fo ON fo.id = m.foto_id
          JOIN public.colaboradores c ON c.id = m.colaborador_id
         WHERE m.data_referencia BETWEEN :h AND :f AND m.status <> 'REJEITADA' {filtro}
         ORDER BY m.colaborador_id, m.timestamp_servidor""",
                      h=inicio - dt.timedelta(days=JANELA_PADRAO), **params)
    por_pessoa: dict[int, list] = {}
    por_obra_dia: dict[tuple, list] = {}
    for l in linhas:
        por_pessoa.setdefault(l["colaborador_id"], []).append(l)
        if l["nova"]:
            por_obra_dia.setdefault((l["obra_id"], l["data_referencia"]), []).append(l)
    pares = [p for grupo in por_pessoa.values() for p in fotos_repetidas(grupo)]
    pares += [p for grupo in por_obra_dia.values() for p in fotos_repetidas(grupo)
              if p[0]["colaborador_id"] != p[1]["colaborador_id"]]
    for a, b in pares:
        a, b = sorted((a, b), key=lambda x: x["timestamp_servidor"])
        # PESSOAS DIFERENTES, O MESMO APARELHO (06/11/2026, o dono: "é problema de sistema (…) ficou em cache, sei lá,
        # e acabou mandando a mesma foto duas vezes"): é a câmera do ponto da obra que travou na imagem de quem bateu
        # antes — problema do aparelho, não fraude de ninguém. O aplicativo passou a religar a câmera nesse caso.
        if (a["colaborador_id"] != b["colaborador_id"] and a.get("dispositivo_id")
                and a.get("dispositivo_id") == b.get("dispositivo_id")):
            _registrar(conn, vistos, chave=f"CAMERA_TRAVADA:{b['marcacao_id']}:{a['marcacao_id']}",
                       codigo="CAMERA_TRAVADA",
                       mensagem=f"{b['nome']}: a foto da batida de {horario.para_local(b['timestamp_servidor']):%d/%m %H:%M} "
                                f"é a imagem de {a['nome']} ({horario.para_local(a['timestamp_servidor']):%d/%m %H:%M}), "
                                "no mesmo aparelho — a câmera travou; a batida está sem foto válida, não é fraude da pessoa",
                       colaborador_id=b["colaborador_id"], obra_id=b["obra_id"], data=b["data_referencia"])
            db.executar(conn, """UPDATE ponto.alertas SET situacao = 'RESOLVIDO', tratado_em = now(),
                                        tratado_por = 'o próprio sistema (era a câmera do aparelho travada)'
                                  WHERE chave = :k AND situacao = 'ABERTO'""",
                        k=f"FOTO_REPETIDA:{b['marcacao_id']}:{a['marcacao_id']}")
            contagem["CAMERA_TRAVADA"] += 1
            continue
        outra = "" if a["colaborador_id"] == b["colaborador_id"] else f" (a outra é de {a['nome']})"
        _registrar(conn, vistos, chave=f"FOTO_REPETIDA:{b['marcacao_id']}:{a['marcacao_id']}",
                   codigo="FOTO_REPETIDA",
                   mensagem=f"{b['nome']}: a foto da batida de "
                            f"{horario.para_local(b['timestamp_servidor']):%d/%m %H:%M} é a mesma de "
                            f"{horario.para_local(a['timestamp_servidor']):%d/%m %H:%M}{outra} — "
                            "foto reaproveitada, não tirada na hora",
                   colaborador_id=b["colaborador_id"], obra_id=b["obra_id"], data=b["data_referencia"])
        contagem["FOTO_REPETIDA"] += 1

    # --- fila rápida no mesmo aparelho ----------------------------------------
    por_aparelho: dict[int, list] = {}
    for l in db.todos(conn, f"""
        SELECT m.id, m.colaborador_id, m.obra_id, m.dispositivo_id, m.timestamp_servidor,
               m.data_referencia, d.descricao, {"m.identificacao" if db.tem_003(conn) else "NULL::text"} AS identificacao
          FROM ponto.marcacoes m JOIN ponto.dispositivos d ON d.id = m.dispositivo_id
         WHERE m.data_referencia BETWEEN :i AND :f AND m.status <> 'REJEITADA'
         ORDER BY m.dispositivo_id, m.timestamp_servidor""", i=inicio, f=fim):
        por_aparelho.setdefault(l["dispositivo_id"], []).append(l)
    for batidas in por_aparelho.values():
        for fila in sequencias_rapidas(batidas):
            primeira = fila[0]
            pessoas = len({x["colaborador_id"] for x in fila})
            _registrar(conn, vistos, chave=f"SEQUENCIA_RAPIDA:{primeira['dispositivo_id']}:{primeira['id']}",
                       codigo="SEQUENCIA_RAPIDA",
                       mensagem=f"Aparelho “{primeira['descricao'] or 'sem nome'}”: {pessoas} pessoas "
                                f"bateram em sequência, com menos de {SEQUENCIA_SEGUNDOS} s entre uma e "
                                f"outra, às {horario.para_local(primeira['timestamp_servidor']):%H:%M} de "
                                f"{primeira['data_referencia']:%d/%m} — confira as fotos no mosaico",
                       obra_id=primeira["obra_id"], data=primeira["data_referencia"])
            contagem["SEQUENCIA_RAPIDA"] += 1
            # Encerrada a coleta (a rotina roda no dia seguinte), o QR do WhatsApp
            # de quem passou pela fila é TROCADO: se alguém juntou prints de QR
            # dos colegas, eles param de valer (pedido do dono, 06/10/2026).
            if db.tem_003(conn):
                from . import envios
                for cid in sorted({x["colaborador_id"] for x in fila if x.get("identificacao") == "QR_WHATSAPP"}):
                    envios.pedir_qr(conn, int(cid), motivo="GESTAO", por="sinal de fraude: fila rápida no aparelho")
                    contagem["QR_TROCADO"] += 1

    # --- o rosto que não confere (Amazon Rekognition, rosto.py) ----------------
    if db.tem_coluna(conn, "conferencias_rosto", "marcacao_id"):
        for r in db.todos(conn, """
            SELECT m.id, m.colaborador_id, m.obra_id, m.data_referencia, m.timestamp_servidor, c.nome,
                   r.resultado, r.detalhe,
                   -- quantas vezes nos 60 dias até esta (confianca.py: falso alarme aprovado não conta)
                   (SELECT count(*) FROM ponto.conferencias_rosto r2 JOIN ponto.marcacoes m2 ON m2.id = r2.marcacao_id
                     WHERE m2.colaborador_id = m.colaborador_id AND r2.resultado IN ('OUTRA_PESSOA', 'SEM_ROSTO')
                       AND NOT (r2.resultado = 'OUTRA_PESSOA' AND m2.status = 'VALIDA')
                       AND r2.conferido_em <= r.conferido_em
                       AND r2.conferido_em > r.conferido_em - interval '60 days') AS vezes
              FROM ponto.conferencias_rosto r JOIN ponto.marcacoes m ON m.id = r.marcacao_id
              JOIN public.colaboradores c ON c.id = m.colaborador_id
             WHERE r.resultado IN ('OUTRA_PESSOA', 'SEM_ROSTO') AND m.data_referencia BETWEEN :i AND :f""",
                i=inicio, f=fim):
            vezes = int(r.get("vezes") or 0)
            _registrar(conn, vistos, chave=f"ROSTO_NAO_CONFERE:{r['id']}", codigo="ROSTO_NAO_CONFERE",
                       mensagem=(f"{r['nome']}: a foto da batida de "
                                 f"{horario.para_local(r['timestamp_servidor']):%d/%m às %H:%M} "
                                 + ("não confere com a foto cadastral" if r["resultado"] == "OUTRA_PESSOA"
                                    else "não mostra rosto")
                                 + (f" ({r['detalhe']})" if r["detalhe"] else "")
                                 + (f" — REINCIDENTE: {vezes}ª vez em 60 dias, volta a ser conferido em tudo"
                                    if vezes >= 2 else "") + " — confira no mosaico"),
                       colaborador_id=r["colaborador_id"], obra_id=r["obra_id"], data=r["data_referencia"])
            contagem["ROSTO_NAO_CONFERE"] += 1

    # --- QR antigo e CPFs errados (o que o tablet recusou) ---------------------
    inicio_ts = dt.datetime.combine(inicio, dt.time(0), tzinfo=horario.FUSO)
    fim_ts = dt.datetime.combine(fim + dt.timedelta(days=1), dt.time(0), tzinfo=horario.FUSO)
    for r in db.todos(conn, """
        SELECT c.id AS colaborador_id, c.nome, c.obra_id,
               (r.criado_em AT TIME ZONE 'America/Fortaleza')::date AS dia, count(*) AS n
          FROM ponto.recusas r JOIN public.colaboradores c
            ON regexp_replace(c.cpf, '\\D', '', 'g') = r.cpf_informado
         WHERE r.motivo LIKE 'QR Code antigo%' AND r.criado_em >= :a AND r.criado_em < :b
         GROUP BY c.id, c.nome, c.obra_id, dia""", a=inicio_ts, b=fim_ts):
        if colaborador_ids is not None and r["colaborador_id"] not in colaborador_ids:
            continue
        _registrar(conn, vistos, chave=f"QR_ANTIGO_USADO:{r['colaborador_id']}:{r['dia'].isoformat()}",
                   codigo="QR_ANTIGO_USADO",
                   mensagem=f"{r['nome']}: QR Code antigo mostrado {r['n']} vez(es) em {r['dia']:%d/%m} "
                            "— pode haver cópia do QR com outra pessoa",
                   colaborador_id=r["colaborador_id"], obra_id=r["obra_id"], data=r["dia"])
        contagem["QR_ANTIGO_USADO"] += 1
    for r in db.todos(conn, """
        SELECT r.device_uuid, (r.criado_em AT TIME ZONE 'America/Fortaleza')::date AS dia,
               count(*) AS n, max(d.descricao) AS descricao
          FROM ponto.recusas r LEFT JOIN ponto.dispositivos d ON d.device_uuid = r.device_uuid
         WHERE r.motivo = 'CPF não identificado no tablet' AND r.criado_em >= :a AND r.criado_em < :b
         GROUP BY r.device_uuid, dia HAVING count(*) >= :m""", a=inicio_ts, b=fim_ts,
                         m=TENTATIVAS_CPF_MIN):
        _registrar(conn, vistos, chave=f"TENTATIVAS_DE_CPF:{r['device_uuid']}:{r['dia'].isoformat()}",
                   codigo="TENTATIVAS_DE_CPF",
                   mensagem=f"Aparelho “{r['descricao'] or 'sem nome'}”: {r['n']} CPFs que não são de "
                            f"ninguém da obra em {r['dia']:%d/%m} — alguém testando CPFs, ou cadastro faltando",
                   data=r["dia"])
        contagem["TENTATIVAS_DE_CPF"] += 1

    # --- tentou bater fora da área da obra (a cerca bloqueia desde 04/10/2026)
    # Quem foi barrado pode estar em serviço externo de verdade: o alerta é
    # para alguém confirmar e, se for o caso, lançar o ajuste da batida.
    for r in db.todos(conn, """
        SELECT c.id AS colaborador_id, c.nome, c.obra_id,
               (r.criado_em AT TIME ZONE 'America/Fortaleza')::date AS dia, count(*) AS n,
               min(r.motivo) AS exemplo
          FROM ponto.recusas r JOIN public.colaboradores c
            ON regexp_replace(c.cpf, '\\D', '', 'g') = r.cpf_informado
         WHERE (r.motivo LIKE 'fora da área da obra%' OR r.motivo LIKE 'localização desligada%')
           AND r.criado_em >= :a AND r.criado_em < :b
         GROUP BY c.id, c.nome, c.obra_id, dia""", a=inicio_ts, b=fim_ts):
        if colaborador_ids is not None and r["colaborador_id"] not in colaborador_ids:
            continue
        _registrar(conn, vistos, chave=f"BATIDA_RECUSADA_FORA_DA_OBRA:{r['colaborador_id']}:{r['dia'].isoformat()}",
                   codigo="BATIDA_RECUSADA_FORA_DA_OBRA",
                   mensagem=f"{r['nome']}: {r['n']} tentativa(s) de bater ponto fora da área da obra em "
                            f"{r['dia']:%d/%m} ({r['exemplo']}) — se estava em serviço fora, lançar o ajuste "
                            "da batida",
                   colaborador_id=r["colaborador_id"], obra_id=r["obra_id"], data=r["dia"])
        contagem["BATIDA_RECUSADA_FORA_DA_OBRA"] += 1

    # --- tentou bater por aparelho não liberado (30/11/2026, o dono, vendo "batida RECUSADA — aparelho pendente" no
    # registro do servidor: "essas recusas foram ignoradas?"). Eram: ficavam gravadas, mas ninguém era avisado — e a
    # pessoa, achando que bateu, aparecia com batida faltando. O alerta diz quem, quantas vezes e o código do aparelho.
    for r in db.todos(conn, """
        SELECT c.id AS colaborador_id, c.nome, c.obra_id,
               (r.criado_em AT TIME ZONE 'America/Fortaleza')::date AS dia, count(*) AS n,
               min(r.motivo) AS exemplo, min(r.device_uuid) AS device_uuid
          FROM ponto.recusas r JOIN public.colaboradores c
            ON regexp_replace(c.cpf, '\\D', '', 'g') = r.cpf_informado
         WHERE (r.motivo IN ('aparelho pendente', 'aparelho bloqueado', 'aparelho desconhecido ou token inválido')
                OR r.motivo LIKE 'a liberação deste aparelho venceu%')
           AND r.criado_em >= :a AND r.criado_em < :b
         GROUP BY c.id, c.nome, c.obra_id, dia""", a=inicio_ts, b=fim_ts):
        if colaborador_ids is not None and r["colaborador_id"] not in colaborador_ids:
            continue
        from .dispositivos import codigo_curto
        cod = codigo_curto(r["device_uuid"]) if r["device_uuid"] else ""
        _registrar(conn, vistos, chave=f"BATIDA_RECUSADA_APARELHO:{r['colaborador_id']}:{r['dia'].isoformat()}",
                   codigo="BATIDA_RECUSADA_APARELHO",
                   mensagem=f"{r['nome']}: {r['n']} tentativa(s) de bater ponto por um celular não liberado em "
                            f"{r['dia']:%d/%m} ({r['exemplo']}{f', aparelho de código {cod}' if cod else ''}) — nada "
                            "foi gravado; se o celular é dela, aprovar o aparelho e lançar o ajuste das batidas",
                   colaborador_id=r["colaborador_id"], obra_id=r["obra_id"], data=r["dia"])
        contagem["BATIDA_RECUSADA_APARELHO"] += 1

    # --- mosaico obrigatório sem conferência ---------------------------------
    for m in db.todos(conn, """
        SELECT mo.obra_id, mo.data, mo.avisado_em, o.codigo, u.nome AS responsavel
          FROM ponto.mosaicos mo JOIN public.obras o ON o.id = mo.obra_id
          LEFT JOIN public.usuarios u ON u.id = mo.responsavel_id
         WHERE mo.situacao = 'PENDENTE' AND mo.obrigatorio AND mo.data <= :f""",
                      f=fim - dt.timedelta(days=1)):
        quem = m["responsavel"] or "sem responsável definido"
        extra = "" if m["avisado_em"] else " (o responsável não recebeu o aviso: falta telefone no cadastro)"
        _registrar(conn, vistos, chave=mosaico.chave_do_alerta(m["obra_id"], m["data"]),
                   codigo="MOSAICO_PENDENTE",
                   mensagem=f"Obra {m['codigo']}: o mosaico de fotos de {m['data']:%d/%m} está sem "
                            f"conferência — responsável: {quem}{extra}",
                   obra_id=m["obra_id"], data=m["data"])
        contagem["MOSAICO_PENDENTE"] += 1
    return contagem


# ---------------------------------------------------------------------------
# Leitura e tratamento
# ---------------------------------------------------------------------------
# AS FOTOS DO ALERTA (06/11/2026, o dono: "eu não consigo ver daqui da tela do alerta (…) era para aparecer aqui:
# essa foto está igual a essa outra (…) 500 alertas, como é que eu vou dar 50 cliques para resolver uma pessoa?"):
# as batidas que o alerta compara saem na própria linha, e a foto de cadastro quando o assunto é o rosto.
FOTOS_DO_ALERTA = {"FOTO_REPETIDA": ("esta batida", "a mesma foto, antes"),
                   "CAMERA_TRAVADA": ("esta batida", "a imagem de quem bateu antes"),
                   "ROSTO_NAO_CONFERE": ("a foto da batida",),
                   "DOIS_LUGARES": ("uma batida", "a outra batida"),
                   "BATIDA_EM_ANALISE_PARADA": ("a batida em análise",)}


def fotos_do_alerta(codigo: str, chave: str) -> list[dict]:
    """PURA. As batidas (com o rótulo) que a chave do alerta aponta."""
    rotulos = FOTOS_DO_ALERTA.get(codigo)
    if not rotulos:
        return []
    ids = str(chave or "").split(":")[1:1 + len(rotulos)]
    return [{"marcacao_id": int(i), "rotulo": r} for i, r in zip(ids, rotulos) if i.isdigit()]


# OS FILTROS DA TELA (10/11/2026, o dono: "está exibindo 500 por página, só que não tem paginação (…) não posso filtrar
# por data, período (…) eu quero visualizar só coisa do mês anterior, para tratar. Está tudo misturado"). Um lugar só
# monta o WHERE: a lista, a contagem por tipo, a contagem por obra e o total usam o MESMO recorte.
POR_PAGINA = (50, 100, 200)


def _onde(conn: Connection, *, obras: Optional[list[int]] = None, situacao: Optional[str] = "ABERTO",
          gravidade: Optional[str] = None, codigo: Optional[str] = None, de: Optional[dt.date] = None,
          ate: Optional[dt.date] = None, obra_id: Optional[int] = None, busca: Optional[str] = None) -> tuple[str, dict]:
    """O WHERE dos alertas (com o JOIN da pessoa já feito como `c`). O período é o DIA do alerta (data_referencia):
    com período, o alerta sem dia não entra."""
    from . import vigencia
    sql = " WHERE (a.data_referencia IS NULL OR a.data_referencia >= :vale)"
    # O ponto vale a partir de 16/10/2026 (vigencia.py): alerta de antes não aparece.
    params: dict = {"vale": vigencia.inicio(conn)}
    if situacao:
        sql += " AND a.situacao = :s"
        params["s"] = situacao
    if gravidade:
        sql += " AND a.gravidade = :g"
        params["g"] = gravidade
    if codigo:
        sql += " AND a.codigo = :cod"
        params["cod"] = str(codigo).upper()
    if obras is not None:
        sql += " AND a.obra_id = ANY(:obras)"
        params["obras"] = list(obras) or [0]
    if obra_id:
        sql += " AND a.obra_id = :obra"
        params["obra"] = int(obra_id)
    if de:
        sql += " AND a.data_referencia >= :de"
        params["de"] = de
    if ate:
        sql += " AND a.data_referencia <= :ate"
        params["ate"] = ate
    busca = " ".join(str(busca or "").split())
    if busca:
        digitos = "".join(ch for ch in busca if ch.isdigit())
        sql += " AND (c.nome ILIKE :busca" + (" OR c.cpf LIKE :dig" if digitos else "") + ")"
        params["busca"] = f"%{busca}%"
        if digitos:
            params["dig"] = f"%{digitos}%"
    return sql, params


_DE = """ FROM ponto.alertas a
          LEFT JOIN public.colaboradores c ON c.id = a.colaborador_id
          LEFT JOIN public.obras o ON o.id = a.obra_id"""


def contar_por_tipo(conn: Connection, *, codigo: Optional[str] = None, **filtros) -> list[dict]:
    """Quantos alertas de cada tipo, com os mesmos filtros da lista (menos o próprio tipo) — para o filtro "Tipo"."""
    onde, params = _onde(conn, **filtros)
    linhas = db.todos(conn, "SELECT a.codigo, count(*) AS n" + _DE + onde + " GROUP BY a.codigo", **params)
    return sorted(({"codigo": l["codigo"], "rotulo": ROTULO.get(l["codigo"], l["codigo"]), "n": int(l["n"])}
                   for l in linhas), key=lambda x: (-x["n"], x["rotulo"]))


def contar_por_obra(conn: Connection, *, obra_id: Optional[int] = None, **filtros) -> list[dict]:
    """Quantos alertas de cada obra, com os mesmos filtros (menos a própria obra) — para o filtro "Obra"."""
    onde, params = _onde(conn, **filtros)
    linhas = db.todos(conn, "SELECT a.obra_id, o.codigo, o.nome, count(*) AS n" + _DE + onde
                      + " GROUP BY a.obra_id, o.codigo, o.nome", **params)
    return sorted(({"obra_id": l["obra_id"], "codigo": l["codigo"] or "sem obra", "nome": l["nome"] or "",
                    "n": int(l["n"])} for l in linhas), key=lambda x: (x["obra_id"] is None, x["codigo"]))


def _ordem(ordem: str) -> str:
    dia = "ASC NULLS LAST" if ordem == "ANTIGOS" else "DESC NULLS LAST"
    return f""" ORDER BY CASE a.gravidade WHEN 'URGENTE' THEN 0 WHEN 'ATENCAO' THEN 1 ELSE 2 END,
                        a.data_referencia {dia}, a.id {"ASC" if ordem == "ANTIGOS" else "DESC"}"""


def _preparar(conn: Connection, linhas: list[dict]) -> list[dict]:
    saida = []
    for a in linhas:
        a["rotulo"] = ROTULO.get(a["codigo"], a["codigo"])
        a["fotos"] = fotos_do_alerta(a["codigo"], a["chave"])
        saida.append(a)
    _fotos_escuras(conn, [a for a in saida if a["codigo"] == "FOTO_ESCURA"])
    _funcao_dia_e_feriado(conn, saida)
    for a in saida:
        a["data_referencia"] = a["data_referencia"].isoformat() if a["data_referencia"] else None
        a["criado_em"] = horario.texto(a["criado_em"])
        a["tratado_em"] = horario.texto(a["tratado_em"])
    return saida


def listar(conn: Connection, *, obras: Optional[list[int]] = None, situacao: str = "ABERTO",
           gravidade: Optional[str] = None, limite: int = 500, codigo: Optional[str] = None) -> list[dict]:
    onde, params = _onde(conn, obras=obras, situacao=situacao, gravidade=gravidade, codigo=codigo)
    params["lim"] = max(1, min(int(limite), 2000))
    return _preparar(conn, db.todos(conn, "SELECT a.*, c.nome AS colaborador, o.codigo AS obra" + _DE + onde
                                    + _ordem("RECENTES") + " LIMIT :lim", **params))


def pagina(conn: Connection, *, pagina: int = 1, por_pagina: int = 100, ordem: str = "RECENTES", **filtros) -> dict:
    """Uma página da lista, com o total do recorte e as contagens para os filtros da barra."""
    por_pagina = int(por_pagina) if int(por_pagina or 0) in POR_PAGINA else 100
    onde, params = _onde(conn, **filtros)
    total = int(db.um(conn, "SELECT count(*) AS n" + _DE + onde, **params)["n"])
    paginas = max(1, -(-total // por_pagina))
    pagina = min(max(1, int(pagina or 1)), paginas)
    params.update(lim=por_pagina, desloc=(pagina - 1) * por_pagina)
    lista = _preparar(conn, db.todos(conn, "SELECT a.*, c.nome AS colaborador, o.codigo AS obra" + _DE + onde
                                     + _ordem(ordem) + " LIMIT :lim OFFSET :desloc", **params))
    return {"alertas": lista, "total": total, "pagina": pagina, "paginas": paginas, "por_pagina": por_pagina,
            "tipos": contar_por_tipo(conn, **filtros),
            "obras": contar_por_obra(conn, **filtros)}


def _funcao_dia_e_feriado(conn: Connection, lista: list[dict]) -> None:
    """A FUNÇÃO DA PESSOA, O DIA DA SEMANA E O FERIADO na linha do alerta (13/11/2026, o dono: "em alerta mostrar a
    função do colaborador (…) exibir o dia da semana e informar se for feriado"). O feriado é o da obra do alerta,
    pelo mesmo calendário do espelho (nacional, estadual e municipal)."""
    from . import feriados
    funcoes = cadastros.funcoes_de(conn, sorted({int(a["colaborador_id"]) for a in lista if a.get("colaborador_id")}))
    datas = [a["data_referencia"] for a in lista if a.get("data_referencia")]
    cal = feriados.Calendario(conn, min(datas), max(datas)) if datas else None
    for a in lista:
        d = a.get("data_referencia")
        a["funcao"] = funcoes.get(int(a["colaborador_id"])) if a.get("colaborador_id") else None
        a["dia_semana"] = escalas.DIAS[d.weekday()] if d else None
        try:
            a["feriado"] = cal.feriado(d, a.get("obra_id")) if (cal and d) else None
        except Exception:  # noqa: BLE001 — feriado ilegível não derruba a lista
            a["feriado"] = None


def _fotos_escuras(conn: Connection, lista: list[dict]) -> None:
    """A foto escura (06/11/2026, o dono: "não aparece qual é a foto de qual batida (…) pra gente já ver por que tá
    escura, entender se já pode dispensar"): as batidas do dia daquela pessoa com a foto escura ou lisa."""
    if not lista:
        return
    from . import mosaico
    pares = {(a["colaborador_id"], a["data_referencia"]) for a in lista if a.get("colaborador_id") and a.get("data_referencia")}
    if not pares:
        return
    linhas = db.todos(conn, f"""
        SELECT m.id, m.colaborador_id, m.data_referencia, m.timestamp_servidor
          FROM ponto.marcacoes m JOIN ponto.fotos fo ON fo.id = m.foto_id
         WHERE m.colaborador_id = ANY(:ids) AND m.data_referencia = ANY(:dias) AND m.status <> 'REJEITADA'
           AND (fo.luminancia < {mosaico.LIMIAR_ESCURA} OR fo.contraste < {mosaico.LIMIAR_LISA})
         ORDER BY m.timestamp_servidor""", ids=sorted({p[0] for p in pares}), dias=sorted({p[1] for p in pares}))
    por = {}
    for l in linhas:
        por.setdefault((l["colaborador_id"], l["data_referencia"]), []).append(
            {"marcacao_id": int(l["id"]), "rotulo": f"batida das {horario.para_local(l['timestamp_servidor']):%H:%M}"})
    for a in lista:
        a["fotos"] = por.get((a["colaborador_id"], a["data_referencia"]), [])


def tratar(conn: Connection, alerta_id: int, *, situacao: str, nota: str, por: str,
           obras: Optional[list[int]] = None) -> dict:
    from ..erros import ErroDeValidacao, NaoEncontrado
    situacao = str(situacao or "").upper()
    if situacao not in ("RESOLVIDO", "DISPENSADO", "ABERTO"):
        raise ErroDeValidacao("situação inválida", campo="situacao")
    a = db.um(conn, "SELECT * FROM ponto.alertas WHERE id = :id", id=alerta_id)
    if not a or (obras is not None and a["obra_id"] not in obras):
        raise NaoEncontrado("alerta não encontrado")
    if situacao == "DISPENSADO" and len((nota or "").strip()) < 5:
        raise ErroDeValidacao("diga por que o alerta não precisa de ação", campo="nota")
    db.executar(conn, "UPDATE ponto.alertas SET situacao = :s, nota = :n, tratado_por = :p, "
                      "tratado_em = now() WHERE id = :id",
                s=situacao, n=(nota or "").strip()[:500] or None, p=por[:120], id=alerta_id)
    return db.um(conn, "SELECT * FROM ponto.alertas WHERE id = :id", id=alerta_id)


MAX_TRATAR_DE_UMA_VEZ = 2000


def tratar_varios(conn: Connection, ids: list, *, situacao: str, nota: str, por: str,
                  obras: Optional[list[int]] = None) -> dict:
    """Vários alertas de uma vez (06/11/2026, o dono: "não consigo selecionar várias para marcar como resolvido ou
    dispensar"): a mesma regra de um por um — a nota de quem dispensa vale para todos; o que estiver fora das obras de
    quem trata fica de fora, contado."""
    from ..erros import ErroDeValidacao, NaoEncontrado
    try:
        ids = sorted({int(i) for i in (ids or [])})
    except (TypeError, ValueError):
        raise ErroDeValidacao("lista de alertas ilegível", campo="ids") from None
    if not ids:
        raise ErroDeValidacao("marque ao menos um alerta", campo="ids")
    if len(ids) > MAX_TRATAR_DE_UMA_VEZ:
        raise ErroDeValidacao(f"no máximo {MAX_TRATAR_DE_UMA_VEZ} de uma vez", campo="ids")
    feitos, fora = 0, 0
    for i in ids:
        try:
            tratar(conn, i, situacao=situacao, nota=nota, por=por, obras=obras)
            feitos += 1
        except NaoEncontrado:
            fora += 1
    return {"feitos": feitos, "fora": fora}


def _obra_em_que_bate(conn: Connection, ids: list, dia: dt.date) -> dict:
    """{colaborador_id: "CÓDIGO — Nome"} da obra em que a pessoa mais bateu nos 30 dias até `dia`."""
    if not ids:
        return {}
    linhas = db.todos(conn, """
        SELECT DISTINCT ON (m.colaborador_id) m.colaborador_id, o.codigo, o.nome
          FROM ponto.marcacoes m JOIN public.obras o ON o.id = m.obra_id
         WHERE m.colaborador_id = ANY(:ids) AND m.status <> 'REJEITADA'
           AND m.data_referencia BETWEEN CAST(:d AS date) - 30 AND :d
         GROUP BY m.colaborador_id, o.codigo, o.nome
         ORDER BY m.colaborador_id, count(*) DESC, max(m.timestamp_servidor) DESC""", ids=[int(i) for i in ids], d=dia)
    return {l["colaborador_id"]: (f"{l['codigo']} — {l['nome']}" if l.get("nome") and l["nome"] != l["codigo"]
                                  else l["codigo"]) for l in linhas}


def resumo_do_dia(conn: Connection, dia: Optional[dt.date] = None,
                  obras: Optional[list[int]] = None) -> str:
    """O texto que vai por WhatsApp. Números contados aqui, não escritos por IA."""
    dia = dia or horario.hoje()
    params: dict = {"d": dia}
    filtro = ""
    if obras is not None:
        filtro = " AND c.obra_id = ANY(:obras)"
        params["obras"] = list(obras) or [0]
    bateram = db.um(conn, f"""
        SELECT count(DISTINCT m.colaborador_id) AS n FROM ponto.marcacoes m
          JOIN public.colaboradores c ON c.id = m.colaborador_id
         WHERE m.data_referencia = :d AND m.status <> 'REJEITADA' {filtro}""", **params)["n"]
    em_analise = db.um(conn, f"""
        SELECT count(*) AS n FROM ponto.marcacoes m JOIN public.colaboradores c ON c.id = m.colaborador_id
         WHERE m.status = 'EM_ANALISE' {filtro}""", **{k: v for k, v in params.items() if k != 'd'})["n"]
    pedidos = db.um(conn, f"""
        SELECT count(*) AS n FROM ponto.ocorrencias oc JOIN public.colaboradores c ON c.id = oc.colaborador_id
         WHERE oc.status IN ('AGUARDANDO_SUPERVISOR', 'AGUARDANDO_DP') {filtro}""",
                   **{k: v for k, v in params.items() if k != 'd'})["n"]
    abertos = listar(conn, obras=obras, situacao="ABERTO", limite=2000)
    por_codigo = Counter(a["codigo"] for a in abertos)
    urgentes = [a for a in abertos if a["gravidade"] == "URGENTE"][:5]
    linhas = [f"📋 Ponto — {dia:%d/%m/%Y}",
              f"• {bateram} pessoa(s) bateram ponto hoje",
              f"• {em_analise} batida(s) em análise esperando decisão",
              f"• {pedidos} pedido(s) esperando aprovação"]
    if por_codigo:
        linhas.append("Alertas abertos:")
        for codigo, n in por_codigo.most_common(8):
            linhas.append(f"  – {ROTULO.get(codigo, codigo)}: {n}")
    if urgentes:
        # a OBRA em que a pessoa tem batido (06/11/2026, o dono: "tem o nome da pessoa (…) mas não tem a obra. Fica mais
        # difícil de localizar"): a dos últimos 30 dias; sem batida, a do alerta
        onde = _obra_em_que_bate(conn, [a["colaborador_id"] for a in urgentes if a.get("colaborador_id")], dia)
        linhas.append("Urgentes:")
        for a in urgentes:
            obra = onde.get(a.get("colaborador_id")) or a.get("obra")
            linhas.append(f"  ⚠️ {a['mensagem']}" + (f" — obra {obra}" if obra else ""))
    linhas.append("Detalhes no ERP › Ponto.")
    return "\n".join(linhas)
