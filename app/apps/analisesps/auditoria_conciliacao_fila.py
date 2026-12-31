# -*- coding: utf-8 -*-
"""
A FILA DA AUDITORIA DE CONCILIAÇÃO — o trabalho longo, fora da página.

Reler a pasta (dezenas de OFX), ler o OMIE (blocos de seis meses, uma chamada
cada) e reanalisar uma conta inteira levam minutos. A página não pode depender
de uma requisição desse tamanho (seção 7.5 da especificação): o pedido entra
aqui, uma linha de trabalho cuida dele, e a tela acompanha.

⚠️ UMA COISA POR VEZ, NO SISTEMA INTEIRO. É o que impede duas leituras do OMIE
ao mesmo tempo — e o OMIE pune pedido repetido com bloqueio ("Consumo redundante
detectado. Aguarde 51 segundos"). O progresso é salvo a cada bloco: se o
serviço reiniciar no meio (o gunicorn recicla o processo), o próximo acesso à
tela retoma do bloco em que parou, sem repetir nenhum.

⚠️ QUANDO O OMIE MANDA ESPERAR: o cliente do OMIE já lê os segundos da mensagem
e espera (até 10 minutos, como na carga do painel). Se mandar esperar mais que
isso, a tarefa volta para a fila com hora marcada e a linha de trabalho para —
nunca repete a mesma consulta em seguida.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import threading
import time

logger = logging.getLogger("analisesps.auditoria_conciliacao")

# Uma tarefa "rodando" sem sinal de vida há mais que isto é dada por morta (o
# processo que a rodava foi reciclado) e é retomada.
SEGUNDOS_SEM_SINAL = 180
TENTATIVAS_POR_BLOCO = 3

_trava = threading.Lock()
_linha: threading.Thread | None = None


def _agora():
    from .horario import agora
    return agora()


def pedir(tipo: str, conta_id: int, quem: str, parametros: dict | None = None,
          acordar_ja: bool = True) -> int:
    """Põe um pedido na fila. Pedido igual que ainda não começou não é repetido."""
    from .db import conexao, consultar_um
    parametros = parametros or {}
    texto = json.dumps(parametros, sort_keys=True, default=str)
    igual = consultar_um(
        "SELECT id FROM analisesps.auditoria_tarefa WHERE tipo = ? AND conta_id = ? "
        "   AND situacao = 'na_fila' AND parametros = CAST(? AS jsonb)",
        (tipo, int(conta_id), texto))
    if igual:
        return igual[0]
    with conexao() as conn:
        cur = conn.execute(
            "INSERT INTO analisesps.auditoria_tarefa (tipo, conta_id, parametros, quem) "
            "VALUES (?, ?, CAST(? AS jsonb), ?) RETURNING id",
            (tipo, int(conta_id), texto, quem))
        novo = cur.fetchone()[0]
        conn.commit()
    if acordar_ja:
        acordar()
    return novo


def acordar() -> bool:
    """Liga a linha de trabalho se há o que fazer e ninguém está fazendo.
    Chamado a cada pedido e a cada abertura da tela — é assim que o trabalho
    interrompido por um reinício volta a andar."""
    global _linha
    from .db import consultar_um
    with _trava:
        if _linha is not None and _linha.is_alive():
            return False
        viva = consultar_um(
            "SELECT count(*) FROM analisesps.auditoria_tarefa WHERE situacao = 'rodando' "
            "   AND batida_em > now() - CAST(? AS interval)", (f"{SEGUNDOS_SEM_SINAL} seconds",))
        if viva and viva[0]:
            return False                 # outro processo está trabalhando
        ha = consultar_um(
            "SELECT count(*) FROM analisesps.auditoria_tarefa WHERE situacao IN "
            "('na_fila', 'rodando')")
        if not ha or not ha[0]:
            return False
        _linha = threading.Thread(target=_trabalhar, name="auditoria-conciliacao", daemon=True)
        _linha.start()
        return True


def _pegar_a_proxima():
    from .db import conexao
    with conexao() as conn:
        cur = conn.execute(
            "UPDATE analisesps.auditoria_tarefa SET situacao = 'rodando', "
            "  iniciada_em = COALESCE(iniciada_em, now()), batida_em = now() "
            " WHERE id = (SELECT id FROM analisesps.auditoria_tarefa "
            "              WHERE (situacao = 'na_fila' OR (situacao = 'rodando' AND "
            "                     batida_em < now() - CAST(? AS interval))) "
            "                AND (esperar_ate IS NULL OR esperar_ate <= now()) "
            "              ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) "
            "RETURNING id, tipo, conta_id, parametros, passos, quem",
            (f"{SEGUNDOS_SEM_SINAL} seconds",))
        linha = cur.fetchone()
        conn.commit()
    return linha


def _bater(tarefa_id: int, progresso: str = "", passos: dict | None = None) -> None:
    from .db import conexao
    with conexao() as conn:
        if passos is None:
            conn.execute("UPDATE analisesps.auditoria_tarefa SET batida_em = now(), "
                         "  progresso = ? WHERE id = ?", (progresso[:500], tarefa_id))
        else:
            conn.execute("UPDATE analisesps.auditoria_tarefa SET batida_em = now(), "
                         "  progresso = ?, passos = CAST(? AS jsonb) WHERE id = ?",
                         (progresso[:500], json.dumps(passos, default=str), tarefa_id))
        conn.commit()


def _fechar(tarefa_id: int, situacao: str, progresso: str = "", erro: str = "",
            esperar_ate=None) -> None:
    from .db import conexao
    with conexao() as conn:
        conn.execute(
            "UPDATE analisesps.auditoria_tarefa SET situacao = ?, progresso = ?, erro = ?, "
            "  esperar_ate = ?, batida_em = now(), "
            "  terminada_em = CASE WHEN ? IN ('feita', 'erro') THEN now() END "
            " WHERE id = ?",
            (situacao, progresso[:500], erro[:2000], esperar_ate, situacao, tarefa_id))
        conn.commit()


def _trabalhar() -> None:
    """A linha de trabalho: pega, faz, pega a próxima. Sai quando a fila esvazia."""
    while True:
        try:
            tarefa = _pegar_a_proxima()
        except Exception:  # noqa: BLE001
            logger.exception("Auditoria: a fila não respondeu")
            return
        if not tarefa:
            return
        tarefa_id, tipo, conta_id, parametros, passos, quem = tarefa
        parametros = parametros if isinstance(parametros, dict) else json.loads(parametros or "{}")
        passos = passos if isinstance(passos, dict) else json.loads(passos or "{}")
        try:
            executar(tarefa_id, tipo, conta_id, parametros, passos, quem)
        except Exception as e:  # noqa: BLE001 — a tarefa falha, a fila segue
            logger.exception("Auditoria: a tarefa %s (%s) falhou", tarefa_id, tipo)
            _fechar(tarefa_id, "erro", erro=str(e))


def executar(tarefa_id: int, tipo: str, conta_id: int, parametros: dict, passos: dict,
             quem: str, cliente_omie=None, cliente_dropbox=None) -> None:
    """Faz UMA tarefa. Separado da linha de trabalho para os testes chamarem."""
    from . import auditoria_conciliacao as aud

    def avisar(texto):
        _bater(tarefa_id, texto)

    if tipo == "pasta":
        r = aud.reler_pasta(conta_id, quem, cliente=cliente_dropbox, avisar=avisar)
        _fechar(tarefa_id, "feita", f"{r['arquivos']} arquivo(s) na pasta, {r['novos']} "
                                    f"novo(s), {r['lidos']} OFX lido(s)")
        pedir("analise", conta_id, quem, acordar_ja=False)
        return
    if tipo == "analise":
        r = aud.analisar(conta_id, avisar=avisar)
        _fechar(tarefa_id, "feita", f"{r['meses']} mês(es), {r['casamentos']} casamento(s), "
                                    f"{r['pendencias']} pendência(s)")
        return
    if tipo == "omie":
        _ler_o_omie(tarefa_id, conta_id, parametros, passos, quem, cliente_omie)
        return
    _fechar(tarefa_id, "erro", erro=f"tipo de tarefa desconhecido: {tipo}")


def _ler_o_omie(tarefa_id, conta_id, parametros, passos, quem, cliente=None) -> None:
    from . import auditoria_conciliacao as aud
    from .formatos import para_data
    from .conciliacao_comparar import ErroDoExtrato

    if not passos.get("blocos"):
        de = para_data(str(parametros.get("de") or "")) or aud.INICIO_PADRAO
        ate = para_data(str(parametros.get("ate") or "")) or aud._hoje()
        cad = aud.conta(conta_id) or {}
        if cad.get("auditar_desde") and not parametros.get("de"):
            de = max(de, cad["auditar_desde"])
        passos = {"blocos": [{"de": a.isoformat(), "ate": b.isoformat(), "situacao": "falta",
                              "tentativas": 0} for a, b in aud.blocos(de, ate)]}
        _bater(tarefa_id, f"{len(passos['blocos'])} bloco(s) a ler", passos)
    if cliente is None:
        from app.apps.painel.sync.omie_client import OmieClient
        cliente = OmieClient.de_ambiente()

    i = 0
    while i < len(passos["blocos"]):
        bloco = passos["blocos"][i]
        if bloco["situacao"] in ("ok", "nao_fecha", "erro", "dividido"):
            i += 1
            continue
        de, ate = dt.date.fromisoformat(bloco["de"]), dt.date.fromisoformat(bloco["ate"])
        _bater(tarefa_id, f"OMIE: bloco {i + 1} de {len(passos['blocos'])} "
                          f"({de:%d/%m/%Y} a {ate:%d/%m/%Y})", passos)
        try:
            r = aud.ler_bloco_do_omie(conta_id, de, ate, quem, cliente=cliente)
        except ErroDoExtrato as e:
            causa = e.__cause__
            segundos = getattr(causa, "segundos", None)
            if segundos:
                # O OMIE mandou esperar mais do que se espera aqui: a tarefa
                # volta para a fila com hora marcada, e a linha para.
                quando = _agora() + dt.timedelta(seconds=int(segundos) + 30)
                _bater(tarefa_id, f"o OMIE pediu {segundos} s de espera", passos)
                _fechar(tarefa_id, "na_fila", f"esperando o OMIE liberar (até {quando:%H:%M})",
                        esperar_ate=quando)
                return
            bloco["tentativas"] = int(bloco.get("tentativas") or 0) + 1
            bloco["erro"] = str(e)[:300]
            if bloco["tentativas"] >= TENTATIVAS_POR_BLOCO:
                bloco["situacao"] = "erro"
                i += 1
            else:
                time.sleep(5)
            continue
        bloco["situacao"] = r["situacao"]
        bloco["leitura_id"] = r["id"]
        # Bloco que não fecha o saldo e tem mais de um mês: lê mês a mês (uma vez).
        if r["situacao"] == "nao_fecha" and (de.year, de.month) != (ate.year, ate.month) \
                and not bloco.get("de_um_bloco"):
            bloco["situacao"] = "dividido"
            meses = [{"de": max(m, de).isoformat(), "ate": min(aud.fim_do_mes(m), ate).isoformat(),
                      "situacao": "falta", "tentativas": 0, "de_um_bloco": True}
                     for m in aud.meses_entre(de, ate)]
            passos["blocos"][i + 1:i + 1] = meses
        i += 1
        _bater(tarefa_id, f"OMIE: bloco {i} de {len(passos['blocos'])} lido", passos)
    ok = sum(1 for b in passos["blocos"] if b["situacao"] == "ok")
    ruins = [b for b in passos["blocos"] if b["situacao"] in ("nao_fecha", "erro")]
    texto = f"{ok} bloco(s) lido(s) e conferido(s)"
    if ruins:
        texto += f"; {len(ruins)} com problema (" + ", ".join(
            f"{b['de']} a {b['ate']}: {b['situacao']}" for b in ruins[:4]) + ")"
    _fechar(tarefa_id, "feita", texto)
    pedir("analise", conta_id, quem, acordar_ja=False)


def estado(conta_id: int | None = None, limite: int = 12) -> list[dict]:
    from .db import consultar
    onde, params = "", []
    if conta_id:
        onde, params = " WHERE t.conta_id = ? ", [int(conta_id)]
    nomes = ["id", "tipo", "conta_id", "conta", "situacao", "progresso", "erro",
             "criada_em", "iniciada_em", "batida_em", "terminada_em", "esperar_ate", "quem",
             "parametros"]
    linhas = consultar(
        "SELECT t.id, t.tipo, t.conta_id, COALESCE(c.nome, ''), t.situacao, t.progresso, "
        "       t.erro, t.criada_em, t.iniciada_em, t.batida_em, t.terminada_em, "
        "       t.esperar_ate, t.quem, t.parametros "
        "  FROM analisesps.auditoria_tarefa t "
        "  LEFT JOIN analisesps.conciliacao_conta c ON c.id = t.conta_id "
        f"{onde} ORDER BY t.id DESC LIMIT ?", tuple(params + [int(limite)]))
    return [dict(zip(nomes, l)) for l in linhas]


ROTULOS = {"pasta": "Reler pasta", "omie": "Reler OMIE", "analise": "Reanalisar"}
