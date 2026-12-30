# -*- coding: utf-8 -*-
"""
O AGENTE DE DP — as sete rotinas, cada uma com liga/desliga e parâmetros.

**A metodologia inteira está em `AGENTE_DP.md`, nesta pasta. Ler lá primeiro:**
este arquivo é a execução dela, não a explicação.

O resumo do desenho, para quem abre o arquivo:

> *"A gente precisa poder ativar e desativar isso aí, que a gente não vai
> começar com ele ativo. A gente precisa definir esses parâmetros: o que é que
> analisa, o que é que não analisa, o que é esperado da contabilidade, qual é o
> tipo de documento."* (dono, 05/11/2026)

**TRÊS MODOS, e o do meio é o que torna isto seguro:**

  · `DESLIGADA` — não roda. É como TODAS nascem.
  · `SUGERE`    — analisa e escreve o que FARIA, para alguém aprovar com um
                  clique. É o modo de ganhar confiança: liga, olha uma semana,
                  e só então promove.
  · `FAZ`       — executa.

**O QUE O AGENTE NUNCA FAZ** (a lista inteira está na §5 do `AGENTE_DP.md`, e
está no código porque regra que só vive em documento não é regra):

  1. não desliga, não admite, não muda salário nem cargo por conta própria;
  2. não manda e-mail para fora sem um pedido registrado antes, com autor;
  3. não conclui procedimento com divergência;
  4. não sobrescreve o que uma pessoa digitou — preenche o vazio;
  5. não inventa: o que ele não leu com certeza fica em branco e marcado;
  6. não age fora do que está ligado;
  7. tudo o que ele faz fica na trilha com a marca `pelo_agente`.

**QUATRO DAS SETE ROTINAS NÃO USAM IA NENHUMA.** Triagem, despacho, cobrança e
vigia são regra de negócio escrita. Isso é de propósito: o agente começa útil e
burro, e fica inteligente depois — em vez de nascer inteligente e errado.
"""
from __future__ import annotations

import json
import logging
from datetime import date, datetime, timezone
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.apps.erp.core import contabilidade as svc_ct
from app.apps.erp.core.cadastros import pessoas as svc_pessoas
from app.apps.erp.core.comum.auditoria import ErroValidacao, registrar_evento
from app.apps.erp.db.models.cadastros import Colaborador, Usuario

logger = logging.getLogger(__name__)

MODOS = ("DESLIGADA", "SUGERE", "FAZ")

# ---------------------------------------------------------------------------
# AS SETE ROTINAS, com o que cada uma analisa e o que NÃO analisa.
#
# O "nao_analisa" não é enfeite de documentação: é o limite escrito, e é o que
# impede a próxima pessoa (ou o próximo chat) de ampliar o agente para dentro de
# decisão que é de gente.
# ---------------------------------------------------------------------------
ROTINAS: dict[str, dict[str, Any]] = {
    "triagem": {
        "nome": "Análise do pedido que chega da obra",
        # ⚑ 20/11/2026 (noite): a análise aparece SOZINHA no pedido, na tela
        # do DP ("O agente conferiu") — `core/dp_analise.py`.
        "quando": "sempre que o pedido é aberto na tela do DP",
        "analisa": "as regras trabalhistas do pedido: no desligamento, o "
                   "contrato de experiência, o aviso proporcional (Lei "
                   "12.506), o último dia e a data de saída, a data-base da "
                   "convenção (indenização adicional), afastamento e "
                   "estabilidade; nas férias, o período aquisitivo, o início "
                   "antes do descanso, o fracionamento, os 30 dias de aviso e "
                   "o prazo para não pagar em dobro; na alteração, redução de "
                   "salário, piso e vigência retroativa; na admissão, o prazo "
                   "do eSocial e o menor de idade; no desconto, a autorização "
                   "e o peso da parcela",
        "nao_analisa": "mérito. Se vale a pena contratar, se o salário é justo, "
                       "se o desligamento é certo — isso é decisão de gente",
        "usa_ia": False,
        "padrao": {"meses_para_ferias": 12},
    },
    "leitura": {
        "nome": "Leitura dos documentos para preencher o cadastro",
        "quando": "quando um documento é anexado ao cadastro de alguém",
        "analisa": "RG, CNH, CPF, CTPS e comprovante de endereço, extraindo os "
                   "campos que estão dentro deles",
        "nao_analisa": "cargo, obra, empresa, vínculo, tipo de contrato e "
                       "salário — nenhum está em documento, e são justamente "
                       "os campos que o formulário precisa ter",
        "usa_ia": True,
        "padrao": {"so_preenche_vazio": True},
    },
    "despacho": {
        "nome": "Despachante da contabilidade",
        # ⚑ 20/11/2026 (noite): agora existe de verdade.
        "quando": "quando o DP atende o pedido (e, no desligamento e no "
                  "desconto, quando o documento assinado volta)",
        "analisa": "monta o pedido à contabilidade já preenchido, em rascunho "
                   "— o DP confere o texto e envia; o que falta no cadastro "
                   "para montar vira recado no pedido",
        "nao_analisa": "se o ato deve ser feito — quem decide admitir, demitir "
                       "ou alterar é gente",
        "usa_ia": False,
        "padrao": {},
    },
    "cobranca": {
        "nome": "Cobrador de prazo",
        "quando": "todo dia, uma vez, a partir das 8h30 (fora das batidas)",
        "analisa": "cada pedido aberto contra o prazo do template",
        "nao_analisa": "pedido que já teve retorno e espera conferência — a "
                       "bola está com a gente, e cobrar quem já respondeu "
                       "queima a relação",
        "usa_ia": False,
        "padrao": {"nao_cobrar_fim_de_semana": True},
    },
    "caixa": {
        "nome": "Leitura da caixa de entrada",
        "quando": "dias úteis, às 8h30, 9h30, 10h30, 11h30, 14h30, 15h30 e "
                  "18h30 — fora das batidas do ponto",
        "analisa": "as mensagens não lidas da caixa: casa cada uma com o "
                   "pedido que a originou (pelo In-Reply-To, pelo número no "
                   "assunto ou pelo CPF), baixa os anexos e arquiva no Drive "
                   "com o tipo que o pedido esperava",
        "nao_analisa": "o CONTEÚDO do documento — isso é a rotina de "
                       "conferência. E não apaga mensagem, não responde "
                       "sozinho e não arquiva anexo em pedido que não casou "
                       "com certeza: anexar a rescisão no pedido de férias é "
                       "pior que não anexar",
        "usa_ia": False,
        "padrao": {"teto_por_rodada": 40},
    },
    "conferencia": {
        # ⚑ CONSTRUÍDA EM 26/11/2026 — `conferencia_retorno.py`. Em FAZ, o
        # retorno que bate com o cadastro é concluído pelo agente (o dono
        # autorizou: *"A conclusão (…) pode"*), com registro no diário.
        "construida": True,
        "nome": "Conferente do retorno da contabilidade",
        "quando": "quando um documento é anexado a um pedido",
        "analisa": "se o documento é o esperado, e se nome, CPF, cargo, salário "
                   "e datas batem com o cadastro",
        "nao_analisa": "nada além dos campos do template — e documento que não "
                       "dá para ler fica para conferência à mão, nunca chutado",
        "usa_ia": True,
        "padrao": {"concluir_sozinho": False},
    },
    "vigia": {
        "nome": "Vigia das pendências",
        "quando": "todo dia",
        # ⚠️ ESTA FRASE ESTAVA MENTINDO ATÉ 18/11/2026, e a mentira aparecia
        # na TELA do agente: ela anunciava "ASO e NR vencendo" e o código não
        # consultava nem um nem outro. Achado conferindo a pergunta dele sobre
        # o retorno de afastamento. Agora a frase e o código dizem o mesmo —
        # e a regra é: ao mexer aqui, mexer nos dois.
        "analisa": "cadastro parado além do prazo, papel que falta para "
                   "admitir, ASO e certificado de NR vencidos ou vencendo, "
                   "volta de afastamento chegando sem o exame de retorno, "
                   "afastamento antigo sem natureza registrada, admissão sem "
                   "ficha de volta, desligamento sem documentação rescisória, "
                   "desligamento em andamento parado ou atrasado, saída da "
                   "carteira sem a confirmação de que a pessoa continua como "
                   "prestador, documentação rescisória assinada esperando o "
                   "DP validar, admissão, alteração de cargo, dependente e "
                   "férias em andamento parados, registro da carteira ainda "
                   "não pedido perto do início (eSocial), férias sem aviso a "
                   "menos de 30 dias, férias chegando (com a confirmação da "
                   "contabilidade ou sem ela), alteração e cancelamento de "
                   "férias sem retorno, cancelamento de desligamento esperando "
                   "o DP ou a contabilidade, rescisão não paga em 10 dias, "
                   "contrato de experiência terminando em 10 dias, férias "
                   "vencendo ou vencidas (e quem está sem o controle de férias "
                   "informado), documento parado na obra sem a assinatura da "
                   "pessoa, pedido de cancelamento ou correção da obra que o "
                   "DP ainda não fez, correção sem a ciência da contabilidade, "
                   "acidente de trabalho sem a contabilidade avisada (CAT em "
                   "1 dia útil), ASO admissional que não veio perto do início, "

                   "ativo sem obra",
        "nao_analisa": "não cobra ninguém — quem cobra é o cobrador, e só o "
                       "que tem pedido aberto",
        "usa_ia": False,
        "padrao": {"dias_parado": 3, "dias_antes_da_volta": 7,
                   "dias_para_vencer": 30},
    },
    "relatorio": {
        "nome": "Relator",
        "quando": "uma vez por dia para o DP, uma por semana para o dono",
        "analisa": "o que entrou, o que saiu, o que está atrasado e com quem "
                   "está a bola",
        "nao_analisa": "nada, porque é só consulta: ele não muda registro "
                       "nenhum nem fala com ninguém de fora",
        "usa_ia": False,
        "padrao": {},
    },
    # ⚑ 01/12/2026 — o dono: *"os ajustes críveis a gente pode deixar já pelo
    # agente e marcar que o agente fez."* Nasce LIGADA (FAZ) por decisão dele —
    # ver `modo_padrao` e `ponto/core/agente_ajustes.py`.
    "ajuste_crivel": {
        "nome": "Aprovador de ajuste de batida crível (ponto)",
        "quando": "dias úteis, às 8h30, 9h30, 10h30, 11h30, 14h30, 15h30 e "
                  "18h30 — fora das batidas do ponto",
        "analisa": "os pedidos de ajuste de batida que a regra do ponto marca "
                   "como CRÍVEIS (uma batida só faltando num dia com as outras, "
                   "ou pedido pelo administrativo da obra, no horário da "
                   "escala, sem nada que peça atenção) — e aprova, assinando "
                   "como agente",
        "nao_analisa": "ajuste de dia inteiro, com foto ou local suspeito, longe "
                       "da escala, tardio ou de quem tem muitos ajustes — esses "
                       "ficam na fila para gente; atestado nunca",
        "usa_ia": False,
        "construida": True,
        "modo_padrao": "FAZ",
        "padrao": {},
    },
}


# ---------------------------------------------------------------------------
# Liga, desliga e parâmetros
# ---------------------------------------------------------------------------
def configuracao(s: Session) -> list[dict[str, Any]]:
    """O estado de cada rotina, do jeito que a tela precisa mostrar."""
    linhas = {r["chave"]: r for r in s.execute(text(
        "SELECT chave, modo, parametros, rodou_em FROM dp_agente_rotinas"
    )).mappings().all()}
    saida = []
    for chave, meta in ROTINAS.items():
        linha = linhas.get(chave) or {}
        params = dict(meta["padrao"])
        params.update(linha.get("parametros") or {})
        saida.append({
            "chave": chave, "nome": meta["nome"], "quando": meta["quando"],
            "analisa": meta["analisa"], "nao_analisa": meta["nao_analisa"],
            "usa_ia": meta["usa_ia"], "construida": meta.get("construida", True),
            "modo": (linha.get("modo") or meta.get("modo_padrao") or "DESLIGADA"),
            "parametros": params,
            "rodou_em": str(linha["rodou_em"]) if linha.get("rodou_em") else None,
        })
    return saida


def modo(s: Session, chave: str) -> str:
    v = s.execute(text("SELECT modo FROM dp_agente_rotinas WHERE chave = :c"),
                  {"c": chave}).scalar()
    return (v or ROTINAS.get(chave, {}).get("modo_padrao") or "DESLIGADA").upper()


def parametros(s: Session, chave: str) -> dict[str, Any]:
    base = dict(ROTINAS.get(chave, {}).get("padrao") or {})
    bruto = s.execute(text("SELECT parametros FROM dp_agente_rotinas "
                           "WHERE chave = :c"), {"c": chave}).scalar()
    base.update(bruto or {})
    return base


def definir(s: Session, chave: str, *, modo_novo: str,
            params: Optional[dict[str, Any]] = None,
            usuario: Optional[Usuario] = None) -> dict[str, Any]:
    if chave not in ROTINAS:
        raise ErroValidacao("Rotina desconhecida.")
    m = (modo_novo or "").strip().upper()
    if m not in MODOS:
        raise ErroValidacao("Modo deve ser DESLIGADA, SUGERE ou FAZ.")
    if m != "DESLIGADA" and ROTINAS[chave].get("construida") is False:
        raise ErroValidacao(f"{ROTINAS[chave]['nome']}: ainda não existe — "
                            "ligar não faria nada.")
    atual = parametros(s, chave)
    atual.update(params or {})
    s.execute(text("""
        INSERT INTO dp_agente_rotinas (chave, modo, parametros, alterado_por,
                                       alterado_em)
        VALUES (:c, :m, CAST(:p AS jsonb), :u, now())
        ON CONFLICT (chave) DO UPDATE
           SET modo = :m, parametros = CAST(:p AS jsonb),
               alterado_por = :u, alterado_em = now()"""),
        {"c": chave, "m": m, "p": json.dumps(atual, ensure_ascii=False),
         "u": usuario.id if usuario else None})
    registrar_evento(s, "agente_dp", 0, "ROTINA_ALTERADA",
                     {"rotina": chave, "modo": m, "parametros": atual},
                     usuario.id if usuario else None)
    s.flush()
    return {"chave": chave, "modo": m, "parametros": atual}


# ---------------------------------------------------------------------------
# AS SUGESTÕES — o modo SUGERE
# ---------------------------------------------------------------------------
def sugerir(s: Session, *, rotina: str, alvo_tipo: str, alvo_id: int,
            acao: str, explicacao: str,
            dados: Optional[dict[str, Any]] = None) -> Optional[int]:
    """Escreve o que o agente FARIA. Devolve None quando já existe igual aberta.

    O índice único parcial do banco garante que a rotina diária não vire um
    monte de linhas iguais — mas quem chama não precisa saber disso, e por isso
    o conflito aqui é silencioso.
    """
    linha = s.execute(text("""
        INSERT INTO dp_agente_sugestoes (rotina, alvo_tipo, alvo_id, acao,
                                         explicacao, dados)
        VALUES (:r, :t, :i, :a, :e, CAST(:d AS jsonb))
        ON CONFLICT DO NOTHING
        RETURNING id"""),
        {"r": rotina, "t": alvo_tipo, "i": alvo_id, "a": acao,
         "e": explicacao,
         "d": json.dumps(dados or {}, ensure_ascii=False, default=str)}
    ).first()
    s.flush()
    return linha.id if linha else None


def sugestoes(s: Session, *, rotina: str = "",
              situacao: str = "ABERTA") -> list[dict[str, Any]]:
    onde = ["g.situacao = :sit"]
    par: dict[str, Any] = {"sit": situacao.upper()}
    if rotina:
        onde.append("g.rotina = :r")
        par["r"] = rotina
    linhas = s.execute(text(f"""
        SELECT g.*, u.nome AS decidido_nome
          FROM dp_agente_sugestoes g
          LEFT JOIN usuarios u ON u.id = g.decidido_por
         WHERE {' AND '.join(onde)}
         ORDER BY g.criado_em DESC LIMIT 300"""), par).mappings().all()
    return [{**{k: (str(v) if k in ("criado_em", "decidido_em") and v is not None
                    else v) for k, v in dict(l).items()},
             "rotina_nome": ROTINAS.get(l["rotina"], {}).get("nome", l["rotina"])}
            for l in linhas]


def aplicar_sugestao(s: Session, sugestao_id: int,
                     usuario: Optional[Usuario]) -> dict[str, Any]:
    """Alguém aprovou: faz o que a sugestão dizia.

    O que ela faz depende da ação, e a lista é FECHADA de propósito — ação que
    não está aqui não é aplicável, e aprovar não pode virar "executa qualquer
    coisa que estava escrita no banco".
    """
    g = s.execute(text("SELECT * FROM dp_agente_sugestoes WHERE id = :id"),
                  {"id": sugestao_id}).mappings().first()
    if g is None:
        from app.apps.erp.core.comum.auditoria import ErroNaoEncontrado
        raise ErroNaoEncontrado("Sugestão não encontrada.")
    if g["situacao"] != "ABERTA":
        raise ErroValidacao(f"Esta sugestão já está {g['situacao'].lower()}.")
    acao, dados = g["acao"], (g["dados"] or {})
    feito: dict[str, Any] = {}

    if acao == "cobrar_pedido":
        feito = svc_ct.cobrar(s, int(g["alvo_id"]), usuario, pelo_agente=True)
    elif acao == "cobrar_devolucao":
        from app.apps.erp.core import portal as svc_portal
        feito = svc_portal.cobrar_devolucao(s, int(g["alvo_id"]), usuario,
                                            pelo_agente=True)
    elif acao == "abrir_pedido":
        feito = svc_ct.abrir(s, {"template": dados.get("template"),
                                 "colaborador_id": g["alvo_id"],
                                 "dados": dados.get("dados") or {}},
                             usuario, pelo_agente=True)
    elif acao == "preencher_cadastro":
        from app.apps.erp.core.arquivo import preenchimento
        feito = preenchimento.aplicar_no_colaborador(
            s, int(g["alvo_id"]), dados.get("campos") or {},
            tipo_codigo=dados.get("tipo_codigo") or "",
            documento_id=dados.get("documento_id"), usuario=usuario)
    elif acao == "concluir_pedido":
        feito = svc_ct.concluir(s, int(g["alvo_id"]), usuario,
                                motivo="retorno conferido pelo agente",
                                pelo_agente=True)
    else:
        raise ErroValidacao(
            f"A ação “{acao}” é só um aviso — não há o que aplicar por aqui.")

    s.execute(text("""UPDATE dp_agente_sugestoes
                         SET situacao = 'APLICADA', decidido_por = :u,
                             decidido_em = now() WHERE id = :id"""),
              {"u": usuario.id if usuario else None, "id": sugestao_id})
    s.flush()
    return {"aplicada": True, "resultado": feito}


def recusar_sugestao(s: Session, sugestao_id: int, usuario: Optional[Usuario],
                     *, motivo: str = "") -> dict[str, Any]:
    s.execute(text("""UPDATE dp_agente_sugestoes
                         SET situacao = 'RECUSADA', decidido_por = :u,
                             decidido_em = now(), motivo = :m
                       WHERE id = :id AND situacao = 'ABERTA'"""),
              {"u": usuario.id if usuario else None,
               "m": (motivo or "").strip() or None, "id": sugestao_id})
    s.flush()
    return {"recusada": True}


# ===========================================================================
# R1 · TRIAGEM — determinística, sem IA
# ===========================================================================
def triagem(s: Session, solicitacao_id: int,
            rascunho: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """Analisa uma solicitação que chegou da obra. NÃO MUDA NADA.

    Devolve `{"falta": [...], "incoerencias": [...], "resumo": "..."}`. A
    diferença entre as duas listas importa: `falta` é dado que não veio e
    volta para quem pediu; `incoerencia` é pedido impossível ou suspeito, e
    quem decide é o DP.

    ⚑ `rascunho` É O QUE O DP ESTÁ PRESTES A GRAVAR, e ele existe desde
    10/11/2026 por uma consequência da separação de campos: salário, cargo
    deferido e matrícula saíram do formulário da obra e passaram a ser do DP.
    Sem isto, a conferência do PISO deixaria de acontecer — ela olhava um
    salário que a obra não informa mais. Agora ela olha o que o DP digitou na
    tela de atender, que é o momento certo: é ali que o valor nasce.
    """
    from app.apps.erp.core import pessoal_solicitacoes as svc_sp

    p = svc_sp.ler(s, solicitacao_id)
    regra = svc_sp.TIPOS.get(p["tipo"], {})
    par = parametros(s, "triagem")
    dados = {**(p.get("dados") or {}),
             **{k: v for k, v in (rascunho or {}).items() if v not in (None, "")}}
    falta, incoerencias = [], []

    # 1. Os campos obrigatórios DAQUELE tipo.
    for campo in regra.get("campos", ()):
        if campo in ("observacao", "observacoes", "descricao", "motivo"):
            continue            # texto livre nunca é obrigatório
        if dados.get(campo) in (None, ""):
            falta.append(campo.replace("_", " "))

    c = s.get(Colaborador, p["colaborador_id"]) if p.get("colaborador_id") else None

    # 2. A coerência. Cada item aqui é um pedido que o DP ia descobrir
    #    impossível só ao abrir — e aí volta para a obra por WhatsApp, e o
    #    pedido anda um dia por pergunta.
    if p["tipo"] == "DESLIGAMENTO" and c is not None:
        if (c.situacao or "").upper() == "DESLIGADO" or c.demissao:
            incoerencias.append(
                f"{c.nome} já está desligado"
                + (f" desde {c.demissao:%d/%m/%Y}" if c.demissao else "")
                + " — este pedido não tem o que desligar")
    if p["tipo"] == "ALTERACAO_CARGO" and dados.get("cargo_id"):
        from app.apps.erp.db.models.cadastros import Cargo
        if s.get(Cargo, int(dados["cargo_id"])) is None:
            incoerencias.append("o cargo pedido não existe no cadastro")
    # O CAMPO DO SALÁRIO SE CHAMA `salario` na fila do DP (não `salario_novo`) —
    # e isto custou um teste vermelho: a peneira de `abrir` descarta o que não
    # está na lista do tipo, então um nome errado aqui olharia um campo que
    # nunca existe e a conferência passaria a vida calada.
    novo_salario = dados.get("salario") or dados.get("salario_novo")
    if c is not None and novo_salario:
        abaixo = _abaixo_do_piso(s, c, novo_salario)
        if abaixo:
            incoerencias.append(abaixo)
    # ⚑ AS REGRAS TRABALHISTAS (20/11/2026, noite) — `dp_analise`. O que ela
    # aponta como atenção entra como incoerência.
    from app.apps.erp.core import dp_analise
    for item in dp_analise.analisar(s, {**p, "dados": dados}):
        if item["ok"] is False:
            incoerencias.append(item["texto"])

    resumo = ("nada a apontar" if not falta and not incoerencias else
              "; ".join(([f"falta: {', '.join(falta)}"] if falta else [])
                        + incoerencias))
    return {"falta": falta, "incoerencias": incoerencias, "resumo": resumo,
            "tipo": p["tipo"], "numero": p.get("numero", "")}


def _abaixo_do_piso(s: Session, c: Colaborador, salario: Any) -> str:
    """O salário pedido fura o piso da convenção da pessoa?

    É a conferência que mais vale a pena automatizar: ninguém sabe de cabeça o
    piso de 62 cargos em 13 convenções, e pagar abaixo do piso é passivo.
    """
    from app.apps.erp.core.cadastros import cargos as svc_cargos
    if not (c.cargo_id and c.convencao_id):
        return ""
    try:
        pedido = svc_pessoas._dec(salario, "salário")
    except ErroValidacao:
        return ""
    if pedido is None:
        return ""
    cc = svc_cargos.cruzamento(s, c.cargo_id, c.convencao_id, criar=False)
    piso = svc_cargos.piso_em(s, cc.id, date.today()) if cc else None
    if piso and pedido < piso:
        return (f"o salário pedido (R$ {pedido}) está ABAIXO do piso da "
                f"convenção (R$ {piso}) para este cargo")
    return ""


# ===========================================================================
# R8 · CAIXA DE ENTRADA — o conserto do ponto cego
#
# O dono: *"Que agente é esse que depende de uma intervenção humana? Aí não é
# agente. (…) o ERP precisa estar fazendo a leitura das caixas de entrada,
# baixando anexo de forma completamente autônoma para saber o que fazer."*
#
# A mecânica está em `core/comum/email_entrada.py`. Aqui fica só o liga/desliga
# e a diferença entre SUGERE e FAZ:
#   · SUGERE → lê a caixa SEM GRAVAR e mostra o que faria, mensagem por
#              mensagem. Nenhum pedido é tocado, nenhum anexo é arquivado, e a
#              mensagem continua não lida no servidor;
#   · FAZ    → arquiva, entrega o retorno ao pedido e marca como lida.
# ===========================================================================
def rodar_caixa(s: Session, usuario: Optional[Usuario] = None) -> dict[str, Any]:
    from app.apps.erp.core.comum import email_entrada

    m = modo(s, "caixa")
    if m == "DESLIGADA":
        return {"modo": m, "olhou": 0}
    try:
        r = email_entrada.rodada(s, usuario, gravar=(m == "FAZ"))
    except (ErroValidacao, email_entrada.ErroDeLeitura) as e:
        # Caixa fora do ar NÃO derruba a rodada do agente: a cobrança e o vigia
        # continuam valendo, e o motivo fica escrito para a tela mostrar.
        logger.warning("ERP/agente: a caixa de entrada não respondeu — %s", e)
        return {"modo": m, "olhou": 0, "erro": str(e)}
    _carimbar(s, "caixa")
    # ⚑ 01/12/2026 — E-MAIL SEM DONO NÃO VIRA MAIS SUGESTÃO. Antes, cada e-mail
    # da caixa do DP que não respondia a um pedido virava uma linha em "O que o
    # agente sugere" — 15 a 20 por dia, sem nada a aplicar, escondendo as
    # sugestões que pedem decisão. Ele concordou em tirar: o e-mail continua não
    # lido na caixa do DP e aparece na aba Caixa de entrada, filtro "Sem dono".
    # As que já tinham se acumulado são recusadas aqui (uma consulta; sem
    # nenhuma aberta, não faz nada).
    s.execute(text("""UPDATE dp_agente_sugestoes
                         SET situacao = 'RECUSADA', decidido_em = now(),
                             motivo = 'e-mail sem dono não vira mais sugestão — está na Caixa de entrada, filtro Sem dono'
                       WHERE acao = 'email_sem_dono' AND situacao = 'ABERTA'"""))
    return {"modo": m, **r}


# ===========================================================================
# R4 · COBRANÇA — a rotina diária, determinística
# ===========================================================================
def _faltas_ainda_nao_foram(s: Session, p: dict[str, Any]) -> bool:
    if p.get("template") != "DESLIGAMENTO":
        return False
    # ⚑ 30/12/2026 — a regra das duas etapas vale também para o pedido antigo
    # sem a marca (`desligamento_processo.em_duas_etapas`).
    from app.apps.erp.core import desligamento_processo as proc
    l = s.execute(text("""
        SELECT p.id, p.situacao, p.dados, sol.dados AS ds,
               EXISTS (SELECT 1 FROM dp_pedidos f
                        WHERE f.solicitacao_id = p.solicitacao_id
                          AND f.template = 'DESLIGAMENTO_FALTAS'
                          AND f.situacao NOT IN ('RASCUNHO', 'CANCELADO')) AS foram
          FROM dp_pedidos p LEFT JOIN dp_solicitacoes sol ON sol.id = p.solicitacao_id
         WHERE p.id = :i"""), {"i": p["id"]}).mappings().first()
    if not l or l["foram"]:
        return False
    return proc.em_duas_etapas(s, dict(l), l["ds"])


def _ja_voltou_por_fora(s: Session, p: dict[str, Any]) -> bool:
    if p.get("template") != "DESLIGAMENTO":
        return False
    sol_id = s.execute(text("SELECT solicitacao_id FROM dp_pedidos WHERE id = :i"),
                       {"i": p["id"]}).scalar()
    if not sol_id:
        return False
    try:
        from app.apps.erp.core import desligamento_processo as proc
        from app.apps.erp.core.pessoal_solicitacoes import ler as ler_sol
        sol = ler_sol(s, int(sol_id))
        marcas = proc._marcas(s, int(sol_id))
        if not proc._passo_seguinte_feito(marcas, proc._devolucao(s, sol, proc._pedido_a_contabilidade(s, sol))):
            return False
        return proc.retorno_por_fora(s, sol, None, "a documentação já tinha ido para a obra")
    except Exception:  # noqa: BLE001 — na dúvida, segue a cobrança normal
        logger.warning("Agente: não consegui olhar o processo do pedido %s", p.get("id"), exc_info=True)
        return False


def _hora_de_cobrar(s: Session, p: dict[str, Any], dia: date) -> bool:
    """A rescisão pela régua dela; o resto, pelo prazo vencido."""
    r = svc_ct.rescisao_a_cobrar(s, p, dia)
    return bool(p.get("atrasado")) if r is None else r


def rodar_cobranca(s: Session, usuario: Optional[Usuario] = None,
                   *, hoje: Optional[date] = None) -> dict[str, Any]:
    """Varre os pedidos vencidos e cobra (ou sugere a cobrança).

    NÃO COBRA NO FIM DE SEMANA quando o parâmetro manda — cobrar no sábado é
    ruído para quem só lê na segunda, e queima a cobrança da segunda.
    """
    # ⚑ 17/12/2026 — antes de cobrar, o que ficou "diferente do cadastro" é
    # conferido de novo: a ficha pode ter sido corrigida, e a régua mudou
    # (abreviação de cargo não é divergência). Erro nosso, conserto nosso —
    # vale com a cobrança desligada.
    try:
        svc_ct.reconferir_divergentes(s)
    except Exception:                                    # noqa: BLE001
        logger.warning("Agente: não consegui reconferir os divergentes", exc_info=True)
    # ⚑ 30/12/2026 — o desligamento marcado como "respondido" antes da leitura
    # inteira é lido de novo, uma vez (o aviso tomado por rescisão).
    try:
        from app.apps.erp.core import conferencia_retorno
        conferencia_retorno.reconferir_retornos_de_rescisao(s)
    except Exception:                                    # noqa: BLE001
        logger.warning("Agente: não consegui reconferir os retornos da rescisão", exc_info=True)
    m = modo(s, "cobranca")
    if m == "DESLIGADA":
        return {"modo": m, "olhou": 0, "cobrou": 0, "sugeriu": 0}
    par = parametros(s, "cobranca")
    dia = hoje or date.today()
    if par.get("nao_cobrar_fim_de_semana", True) and dia.weekday() >= 5:
        return {"modo": m, "olhou": 0, "cobrou": 0, "sugeriu": 0,
                "pulou": "fim de semana"}

    vencidos = svc_ct.listar(s, atrasados=True)
    # ⚑ 17/12/2026 — A RESCISÃO TEM RÉGUA PRÓPRIA: a data do último dia
    # trabalhado, não o prazo gravado (ver `contabilidade.rescisao_a_cobrar`).
    # Sai a que venceu antes da hora; entra a que chegou ao último dia hoje
    # (o prazo dela é hoje, então ainda não aparece como "atrasada").
    for p in svc_ct.listar(s, situacao="ABERTOS"):
        if p["template"] in svc_ct.TEMPLATES_DA_RESCISAO:
            svc_ct.alinhar_prazo_da_rescisao(s, int(p["id"]), dia)
    ja = {p["id"] for p in vencidos}
    vencidos += [p for p in svc_ct.listar(s, situacao="ABERTOS")
                 if p["template"] in svc_ct.TEMPLATES_DA_RESCISAO
                 and p["id"] not in ja]
    cobrou = sugeriu = 0
    # ⚑ 01/12/2026 — NÃO COBRA O QUE JÁ VOLTOU POR FORA: rescisão cujo processo
    # já mandou a documentação para a obra (pelo sistema ou marcado à mão) é
    # dada como devolvida, e sai da cobrança. Ele: "ele tá cobrando algo da
    # contabilidade mas que já afirmamos ter encaminhado pra obra."
    vencidos = [p for p in vencidos if not _ja_voltou_por_fora(s, p)]
    # ⚑ 02/12/2026 — NÃO COBRA QUANDO A VEZ É NOSSA: a contabilidade respondeu
    # (uma dúvida, um pedido de dado) e ainda não respondemos. Ele: "ela
    # respondeu com uma dúvida (…) E o agente já acabou fazendo uma cobrança,
    # só que a gente estava aguardando ainda a nossa resposta."
    vencidos = [p for p in vencidos if not svc_ct.a_vez_e_nossa(s, p["id"])]
    # ⚑ 10/12/2026 — NÃO COBRA A RESCISÃO CUJAS FALTAS AINDA NÃO FORAM: no
    # desligamento em duas etapas, a documentação só foi pedida no segundo
    # e-mail. Enquanto o DP não manda as faltas, a vez é nossa — quem é
    # avisado é o DP (o alerta na fila), não a contabilidade.
    vencidos = [p for p in vencidos if not _faltas_ainda_nao_foram(s, p)]
    # A régua da rescisão (17/12) por último: os filtros de cima valem para
    # ela também — a que já foi para a obra é dada como devolvida já.
    vencidos = [p for p in vencidos if _hora_de_cobrar(s, p, dia)]
    for p in vencidos:
        regra = svc_ct.TEMPLATES.get(p["template"], {})
        texto = (f"o pedido {p['numero']} ({p['template_nome']}) de "
                 f"{p['colaborador_nome']} venceu há {p['dias_atraso']} dia(s) "
                 f"e ainda não teve retorno")
        if p["cobrancas"] >= regra.get("cobrancas", 3):
            texto += " — as cobranças acabaram; é hora de escalar"
        if m == "FAZ":
            try:
                r = svc_ct.cobrar(s, p["id"], usuario, pelo_agente=True)
                cobrou += 1 if r.get("cobrou") else 0
                # ⚑ 01/12/2026 — a cobrança entra no Diário. Ele: "foi algo que
                # ele fez, mas não apareceu aqui. Qual é a diferença?"
                from app.apps.erp.core import agente_diario
                if r.get("cobrou"):
                    agente_diario.registrar(
                        s, "COBROU", f"{p.get('marca') or p['numero']}: cobrei a contabilidade "
                        f"({r.get('vez')}ª cobrança) — {p['template_nome']} de "
                        f"{p['colaborador_nome']}, vencido há {p['dias_atraso']} dia(s)."
                        + (f" Cópia: {r['copia_nos_enviados']}." if r.get("copia_nos_enviados") else ""),
                        pedido_id=p["id"])
                elif r.get("escalou"):
                    agente_diario.registrar(
                        s, "ESCALOU", f"{p.get('marca') or p['numero']}: as cobranças acabaram sem "
                        "retorno da contabilidade — parei de cobrar; é hora de alguém ligar.",
                        pedido_id=p["id"])
                elif r.get("erro"):
                    agente_diario.registrar(
                        s, "NAO_COBROU", f"{p.get('marca') or p['numero']}: a cobrança não saiu — "
                        f"{r['erro']}", pedido_id=p["id"])
            except ErroValidacao as e:
                logger.warning("ERP/agente: não cobrei o pedido %s — %s",
                               p["numero"], e)
        else:
            if sugerir(s, rotina="cobranca", alvo_tipo="dp_pedido",
                       alvo_id=p["id"], acao="cobrar_pedido",
                       explicacao=texto,
                       dados={"numero": p["numero"],
                              "dias_atraso": p["dias_atraso"]}):
                sugeriu += 1
    # AS DEVOLUÇÕES DA OBRA entram na mesma rotina, por canal diferente: a
    # contabilidade é cobrada por e-mail, a obra por WhatsApp. É a divisão que
    # ele definiu, e ter uma rotina só evita dois cobradores com dois critérios
    # de prazo.
    from app.apps.erp.core import portal as svc_portal
    devolucoes = svc_portal.devolucoes_abertas(s, atrasadas=True)
    for d in devolucoes:
        texto = (f"a devolução {d['numero']} ({d['o_que']}) da obra "
                 f"{d['obra'] or '—'} venceu há {d['dias_atraso']} dia(s)")
        if m == "FAZ":
            try:
                rd = svc_portal.cobrar_devolucao(s, d["id"], usuario, pelo_agente=True)
                cobrou += 1
                from app.apps.erp.core import agente_diario
                cid = s.execute(text("SELECT colaborador_id FROM dp_devolucoes WHERE id = :i"),
                                {"i": d["id"]}).scalar()
                agente_diario.registrar(
                    s, "COBROU_OBRA", f"{d['numero']}: cobrei a obra {d['obra'] or '—'} pelo WhatsApp "
                    f"({d['o_que']}) — vencida há {d['dias_atraso']} dia(s); "
                    f"{rd.get('avisados', 0)} de {rd.get('telefones', 0)} telefone(s) avisado(s).",
                    colaborador_id=cid)
            except ErroValidacao as e:
                logger.warning("ERP/agente: não cobrei a devolução %s — %s",
                               d["numero"], e)
        elif sugerir(s, rotina="cobranca", alvo_tipo="dp_devolucao",
                     alvo_id=d["id"], acao="cobrar_devolucao",
                     explicacao=texto, dados={"numero": d["numero"]}):
            sugeriu += 1
    _carimbar(s, "cobranca")
    return {"modo": m, "olhou": len(vencidos) + len(devolucoes),
            "cobrou": cobrou, "sugeriu": sugeriu}


# ===========================================================================
# R6 · VIGIA — a lista do que envelheceu. Não cobra ninguém.
# ===========================================================================
def vigia(s: Session, *, hoje: Optional[date] = None,
          usuario: Optional[Usuario] = None) -> list[dict[str, Any]]:
    """O que está envelhecendo no cadastro. CONSULTA — não muda nada.

    Roda com a rotina desligada também, porque é leitura: desligar o vigia
    desliga o AVISO automático, não a capacidade de olhar.
    """
    dia = hoje or date.today()
    par = parametros(s, "vigia")
    limite = int(par.get("dias_parado") or 3)
    achados: list[dict[str, Any]] = []

    for p in svc_pessoas.fila_do_cadastro(s):
        if (p.get("dias_parado") or 0) >= limite:
            achados.append({
                "tipo": "cadastro_parado", "colaborador_id": p["id"],
                "quem": p["nome"],
                "o_que": (f"parado em “{p['etapa_rotulo']}” há "
                          f"{p['dias_parado']} dias"),
                "o_que_fazer": p["o_que_fazer"]})
        if p.get("falta"):
            achados.append({
                "tipo": "falta_dado", "colaborador_id": p["id"],
                "quem": p["nome"],
                "o_que": "falta para admitir: " + ", ".join(p["falta"]),
                "o_que_fazer": "completar o cadastro"})

    # Admissão de CTPS sem a ficha de registro de volta: o cadastro está
    # concluído aqui dentro e não existe no eSocial. É o pior dos silêncios.
    for linha in s.execute(text("""
        SELECT c.id, c.nome, c.admissao
          FROM colaboradores c
         WHERE c.vinculo = 'CTPS' AND c.situacao = 'ATIVO'
           AND c.demissao IS NULL AND c.admissao IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM documentos d
                            WHERE d.colaborador_id = c.id
                              AND d.tipo_codigo = 'FICHA-REGISTRO')
           AND NOT EXISTS (SELECT 1 FROM dp_pedidos p
                            WHERE p.colaborador_id = c.id
                              AND p.template = 'ASSINATURA_CTPS'
                              AND p.situacao <> 'CANCELADO')
         LIMIT 200""")).mappings().all():
        achados.append({
            "tipo": "admissao_sem_registro", "colaborador_id": linha["id"],
            "quem": linha["nome"],
            "o_que": (f"admitido em {linha['admissao']:%d/%m/%Y} e sem ficha de "
                      "registro nem pedido à contabilidade"),
            "o_que_fazer": "abrir o pedido de assinatura de CTPS"})

    # Desligamento sem a documentação rescisória de volta.
    for linha in s.execute(text("""
        SELECT c.id, c.nome, c.demissao
          FROM colaboradores c
         WHERE c.demissao IS NOT NULL AND c.demissao >= :limite
           AND NOT EXISTS (SELECT 1 FROM documentos d
                            WHERE d.colaborador_id = c.id
                              AND d.tipo_codigo = 'RESCISAO')
         LIMIT 200"""), {"limite": date(dia.year - 1, dia.month, 1)}
    ).mappings().all():
        achados.append({
            "tipo": "desligamento_sem_documento", "colaborador_id": linha["id"],
            "quem": linha["nome"],
            "o_que": (f"saiu em {linha['demissao']:%d/%m/%Y} e não há "
                      "documentação rescisória arquivada"),
            "o_que_fazer": "cobrar a documentação rescisória"})

    # Devolução que a obra não mandou: o documento está num envelope em cima de
    # uma mesa, e o processo parado por causa disso.
    from app.apps.erp.core import portal as svc_portal
    for d in svc_portal.devolucoes_abertas(s, atrasadas=True):
        achados.append({
            "tipo": "devolucao_atrasada",
            "colaborador_id": d.get("colaborador_id") or 0,
            "quem": d.get("pessoa") or d["numero"],
            "o_que": (f"{d['numero']} ({d['o_que']}) está com a obra "
                      f"{d.get('obra') or '—'} há {d['dias_atraso']} dia(s) "
                      "além do prazo"),
            "o_que_fazer": "cobrar a obra pelo WhatsApp"})

    # ⚑ ASO E NR VENCENDO (18/11/2026) — a rotina PROMETIA isto na tela e não
    # fazia. O que resolve já existia: `arquivo.service.vencendo()`. Faltava
    # chamar.
    #
    # ⚑ O SIGILO É O MESMO DO ARQUIVO, e é por isso que `usuario` chegou até
    # aqui: ASO e certificado de NR são documentos PESSOAIS, e quem não pode
    # vê-los no Arquivo não pode vê-los por uma lista de pendências. Reusar
    # `vencendo()` é reusar essa regra — escrever a consulta aqui seria
    # escrever uma segunda regra de sigilo, e as duas divergiriam.
    #
    # Sem usuário (o agente rodando sozinho), `sigilos_visiveis` devolve só
    # ABERTO e estes dois não entram. É o certo: o alerta aparece para a pessoa
    # do DP que roda o agente, que é quem resolve.
    try:
        from app.apps.erp.core.arquivo import service as svc_arquivo
        for d in svc_arquivo.vencendo(
                s, dias=int(par.get("dias_para_vencer") or 30),
                usuario=usuario):
            if (d.get("tipo") or "") not in ("ASO", "CERTIFICADO-NR"):
                continue
            if not d.get("colaborador_id"):
                continue
            venc = d.get("validade")
            quantos = ((date.fromisoformat(venc) - dia).days if venc else None)
            achados.append({
                "tipo": "documento_de_pessoa_vencendo",
                "colaborador_id": int(d["colaborador_id"]),
                "quem": d.get("dono") or "—",
                "o_que": (f"{d.get('tipo_nome') or d.get('tipo')} "
                          + ("VENCIDO" if (quantos is not None and quantos < 0)
                             else f"vence em {quantos} dia(s)")),
                "o_que_fazer": "marcar o exame ou o treinamento"})
    except Exception:
        # Vigia é leitura: uma falha aqui não pode calar as outras pendências.
        logger.exception("Agente DP: falha ao olhar documento vencendo")

    # ⚑ A VOLTA DE AFASTAMENTO CHEGANDO (18/11/2026). Pergunta dele: *"o que o
    # sistema deve pedir pra travar o simples retorno?"*
    #
    # O exame de retorno tem de estar pronto ANTES de a pessoa aparecer na
    # obra — descobrir no dia é descobrir tarde: ou ela trabalha sem exame
    # (ilegal, e é o caso em que um acidente custa caro) ou volta para casa.
    # Por isso o vigia olha a PREVISÃO, não a volta.
    try:
        from app.apps.erp.core.cadastros import afastamentos as svc_afast
        antes = int(par.get("dias_antes_da_volta") or 7)
        for linha in s.execute(text("""
            SELECT a.colaborador_id, a.tipo, a.data_inicio, a.previsao_retorno,
                   c.nome
              FROM colaborador_afastamentos a
              JOIN colaboradores c ON c.id = a.colaborador_id
             WHERE a.data_retorno IS NULL
             LIMIT 300""")).mappings().all():
            falta = svc_afast.o_que_falta_para_voltar(s, linha["colaborador_id"])
            if not falta.get("impede"):
                continue
            prev = linha["previsao_retorno"]
            perto = prev is not None and (prev - dia).days <= antes
            # Sem previsão, o alerta sai do mesmo jeito: afastamento sem
            # previsão de volta é o que some da vista por mais tempo.
            if prev is not None and not perto:
                continue
            quando = (f"volta prevista para {prev:%d/%m/%Y}" if prev
                      else "sem previsão de volta registrada")
            achados.append({
                "tipo": "volta_de_afastamento_sem_o_que_falta",
                "colaborador_id": int(linha["colaborador_id"]),
                "quem": linha["nome"],
                "o_que": f"{quando}; falta: " + " ".join(falta["impede"]),
                "o_que_fazer": "resolver antes de a pessoa aparecer na obra"})
    except Exception:
        logger.exception("Agente DP: falha ao olhar as voltas de afastamento")

    # ⚑ O DESLIGAMENTO EM ANDAMENTO (19/11/2026). Ele: *"pensando em agente
    # de IA, a gente tem que reestruturar todo esse comando para ele
    # funcionar do início ao fim e nada dessas ações se perderem."*
    #
    # Duas coisas viram aviso, e a primeira é a mais séria: a CONTINUIDADE
    # NÃO CONFIRMADA. Enquanto o DP não confirma, a pessoa segue de carteira
    # no cadastro — a folha e a contabilidade enxergam um CTPS que já saiu.
    # A segunda é o processo parado: passo atrasado (a contabilidade passou
    # do prazo) ou nada andando há `dias_parado` dias.
    try:
        from app.apps.erp.core import desligamento_processo as svc_proc
        for d in svc_proc.em_andamento(s):
            if d.get("assinada_a_validar"):
                achados.append({
                    "tipo": "assinada_a_validar",
                    "colaborador_id": d["colaborador_id"] or 0,
                    "quem": d["pessoa"],
                    "o_que": (f"{d['numero']}: a documentação rescisória "
                              "voltou assinada pela obra e espera o DP "
                              "validar o recebimento"),
                    "o_que_fazer": "abrir o pedido e validar"})
            if d["continuidade_a_confirmar"]:
                achados.append({
                    "tipo": "continuidade_a_confirmar",
                    "colaborador_id": d["colaborador_id"] or 0,
                    "quem": d["pessoa"],
                    "o_que": (f"{d['numero']}: o último dia de carteira já "
                              "passou e ninguém confirmou se a pessoa continua "
                              "como prestador — o cadastro segue dizendo CTPS"),
                    "o_que_fazer": "confirmar a continuidade no pedido"})
            elif d["atrasado"] or ((d["dias"] or 0) >= limite
                                   and not d["pode_encerrar"]
                                   and d["cumpridos"] <= 1):
                achados.append({
                    "tipo": "desligamento_parado",
                    "colaborador_id": d["colaborador_id"] or 0,
                    "quem": d["pessoa"],
                    "o_que": (f"{d['numero']}: {d['cumpridos']}/{d['total']} "
                              f"passos; próximo: {d['proximo']}"
                              + (" (atrasado)" if d["atrasado"] else "")),
                    "o_que_fazer": "andar com o desligamento"})
            elif d["pode_encerrar"]:
                achados.append({
                    "tipo": "desligamento_pronto",
                    "colaborador_id": d["colaborador_id"] or 0,
                    "quem": d["pessoa"],
                    "o_que": (f"{d['numero']}: todos os passos cumpridos e o "
                              "pedido ainda aberto"),
                    "o_que_fazer": "encerrar o desligamento"})
    except Exception:
        logger.exception("Agente DP: falha ao olhar os desligamentos em andamento")

    # ⚑ OS PEDIDOS QUE PASSAM PELA CONTABILIDADE (20/11/2026) — admissão,
    # alteração de cargo, dependente, férias, cancelamento. Ele: *"o agente
    # tem que acompanhar."* E os PRAZOS DA LEI, que não perdoam esquecimento:
    #   · eSocial: o registro de quem entra de carteira sai ANTES do 1º dia;
    #   · férias: o aviso à pessoa é com 30 dias de antecedência (CLT art. 135);
    #   · rescisão: paga em até 10 dias da saída (CLT art. 477).
    try:
        from app.apps.erp.core import contabil_processo as svc_contab
        import datetime as _dt
        for d in svc_contab.em_andamento(s):
            dados = d["dados"] or {}

            def _dia(chave):
                try:
                    return _dt.date.fromisoformat(str(dados.get(chave) or "")[:10])
                except ValueError:
                    return None
            sem_pedido = d["proximo"].startswith("Registro da carteira") or \
                d["proximo"].startswith("Pedido à contabilidade")
            inicio = _dia("data_inicio")
            if d["tipo"] in ("CADASTRO", "ADMISSAO_PRESTADOR") and sem_pedido \
                    and inicio and (inicio - dia).days <= 2:
                achados.append({
                    "tipo": "registro_antes_do_inicio",
                    "colaborador_id": d["colaborador_id"] or 0,
                    "quem": d["pessoa"],
                    "o_que": (f"{d['numero']}: começa em {inicio:%d/%m/%Y} e o "
                              "registro da carteira ainda não foi pedido — o "
                              "eSocial exige antes do primeiro dia"),
                    "o_que_fazer": "montar e enviar o pedido de Assinatura de CTPS"})
                continue
            # As férias em andamento são vigiadas pela PROGRAMAÇÃO, logo
            # abaixo (`ferias_sem_confirmacao`) — aqui sairiam em dobro.
            # O cancelamento de desligamento tem vigia próprio, diário.
            if d["tipo"] in ("FERIAS", "CANCELAR_DESLIGAMENTO"):
                continue
            if (d["dias"] or 0) >= limite:
                achados.append({
                    "tipo": "pedido_em_andamento_parado",
                    "colaborador_id": d["colaborador_id"] or 0,
                    "quem": d["pessoa"],
                    "o_que": (f"{d['numero']} em andamento há {d['dias']} dias; "
                              f"próximo: {d['proximo']}"),
                    "o_que_fazer": "andar com o pedido"})
    except Exception:
        logger.exception("Agente DP: falha ao olhar os pedidos em andamento")

    # ⚑ O CANCELAMENTO DE DESLIGAMENTO E AS FÉRIAS (20/11/2026). Ele:
    # *"Imagina desligar uma pessoa que vai continuar trabalhando. É uma falha
    # grave (…) todo mundo envolvido tem que estar avisado."* E das férias:
    # *"o agente de IA no meio acompanhando isso e acompanhando todos."*
    # Estes não esperam "dias parado": aparecem TODO DIA até se resolverem.
    try:
        import datetime as _dt
        for c in s.execute(text("""
            SELECT d.id, d.numero, d.situacao, d.colaborador_id, d.dados,
                   c.nome, c.demissao
              FROM dp_solicitacoes d
              JOIN colaboradores c ON c.id = d.colaborador_id
             WHERE d.tipo = 'CANCELAR_DESLIGAMENTO'
               AND d.situacao IN ('ABERTA', 'EM_ANALISE', 'EM_ANDAMENTO')
             ORDER BY d.id""")).mappings().all():
            if c["situacao"] == "EM_ANDAMENTO":
                o_que = (f"{c['numero']}: o desligamento foi desfeito no "
                         "sistema e a contabilidade ainda não confirmou o "
                         "cancelamento — sem o retorno dela, a rescisão pode "
                         "seguir")
                fazer = "enviar o pedido à contabilidade e cobrar o retorno"
            else:
                saida = (f" a saída está marcada para {c['demissao']:%d/%m/%Y};"
                         if c["demissao"] else "")
                o_que = (f"{c['numero']}: pediram o cancelamento do "
                         f"desligamento e o DP ainda não atendeu —{saida} a "
                         "virada do dia está segurando, mas o ponto corta o "
                         "acesso na data")
                fazer = "atender o cancelamento hoje"
            achados.append({"tipo": "cancelamento_de_desligamento",
                            "colaborador_id": c["colaborador_id"],
                            "quem": c["nome"], "o_que": o_que,
                            "o_que_fazer": fazer})
        # Pedido de férias que o DP ainda não atendeu, perto da data.
        for f in s.execute(text("""
            SELECT d.numero, d.colaborador_id, c.nome,
                   d.dados ->> 'ferias_inicio' AS inicio
              FROM dp_solicitacoes d
              JOIN colaboradores c ON c.id = d.colaborador_id
             WHERE d.tipo IN ('FERIAS', 'ALTERACAO_FERIAS', 'CANCELAMENTO_FERIAS')
               AND d.situacao IN ('ABERTA', 'EM_ANALISE')""")).mappings().all():
            try:
                ini = _dt.date.fromisoformat(str(f["inicio"] or "")[:10])
            except ValueError:
                ini = None
            if ini is None or (ini - dia).days <= 30:
                achados.append({"tipo": "ferias_sem_aviso",
                                "colaborador_id": f["colaborador_id"],
                                "quem": f["nome"],
                                "o_que": (f"{f['numero']}: pedido de férias "
                                          "ainda não atendido"
                                          + (f" — começa em {ini:%d/%m/%Y}"
                                             if ini else "")),
                                "o_que_fazer": "atender e pedir à contabilidade"})
        # A programação: férias chegando, e mudança sem retorno.
        from app.apps.erp.core import ferias as svc_ferias
        for f in svc_ferias.listar(s, desde=dia,
                                   ate=dia + _dt.timedelta(days=30)):
            if f["mudanca"]:
                achados.append({
                    "tipo": "ferias_mudanca_sem_retorno",
                    "colaborador_id": f["colaborador_id"], "quem": f["pessoa"],
                    "o_que": (f"férias de {f['inicio'][8:10]}/{f['inicio'][5:7]}: "
                              f"{f['mudanca']['rotulo']} (pedido "
                              f"{f['mudanca'].get('numero') or '?'})"),
                    "o_que_fazer": "cobrar a contabilidade"})
            elif f["situacao"] == "PEDIDA" and f["faltam_dias"] <= 30:
                achados.append({
                    "tipo": "ferias_sem_confirmacao",
                    "colaborador_id": f["colaborador_id"], "quem": f["pessoa"],
                    "o_que": (f"férias em {f['inicio'][8:10]}/{f['inicio'][5:7]} "
                              "sem a confirmação da contabilidade — o aviso é "
                              "com 30 dias"),
                    "o_que_fazer": "enviar o pedido e cobrar o retorno"})
            elif f["momento"] == "chegando" and f["faltam_dias"] <= 7:
                achados.append({
                    "tipo": "ferias_chegando",
                    "colaborador_id": f["colaborador_id"], "quem": f["pessoa"],
                    "o_que": (f"sai de férias em {f['inicio'][8:10]}/"
                              f"{f['inicio'][5:7]} ({f['dias']} dias, volta "
                              f"{f['retorno'][8:10]}/{f['retorno'][5:7]})"),
                    "o_que_fazer": "lançar as férias no ponto e avisar a obra"})
    except Exception:
        logger.exception("Agente DP: falha ao olhar férias e cancelamentos")

    # ⚑ 20/11/2026 (noite) — O QUE UM COORDENADOR DE DP VIGIA. Ele: *"o
    # coordenador de departamento pessoal tem que estar atento a tudo isso
    # (…) essa demanda ela pode ser mal feita, esquecida, feita de forma
    # equivocada, no tempo errado."*
    try:
        import datetime as _dt
        from app.apps.erp.core import pessoal_experiencia as svc_exp
        # 1. O FIM DO CONTRATO DE EXPERIÊNCIA. *"de repente você quer encerrar
        #    o contrato (…) e por causa de um dia acaba tendo que fazer a
        #    rescisão contratual, dar o aviso."* Sem decisão até o fim, ele se
        #    prorroga sozinho (ou vira indeterminado, no fim da prorrogação).
        for c in s.execute(text("""
            SELECT id, nome, admissao, contrato_experiencia FROM colaboradores
             WHERE UPPER(COALESCE(vinculo, 'CTPS')) = 'CTPS'
               AND UPPER(COALESCE(situacao, 'ATIVO')) = 'ATIVO'
               AND demissao IS NULL AND admissao IS NOT NULL
               AND admissao >= :desde
               AND COALESCE(contrato_experiencia, '') <> ''"""),
                {"desde": dia - _dt.timedelta(days=100)}).mappings().all():
            exp = svc_exp.situacao(c["admissao"], c["contrato_experiencia"], dia)
            if not exp["tem"] or exp["ja_acabou"]:
                continue
            falta = exp["dias_para_o_fim"]
            if falta is not None and falta <= 10:
                fim = (exp["fim_primeira"] if exp["fase"] == "primeira"
                       else exp["fim_total"])
                vira = ("se prorroga sozinho até " + _dt.date.fromisoformat(
                        exp["fim_total"]).strftime("%d/%m/%Y")
                        if exp["fase"] == "primeira" and exp["prorrogavel"]
                        else "vira prazo indeterminado — aí sair custa aviso "
                             "prévio e multa de 40%")
                achados.append({
                    "tipo": "experiencia_vencendo", "colaborador_id": c["id"],
                    "quem": c["nome"],
                    "o_que": (f"o contrato de experiência termina em "
                              f"{_dt.date.fromisoformat(fim):%d/%m/%Y} (faltam "
                              f"{falta} dia(s)); sem decisão, {vira}"),
                    "o_que_fazer": "decidir com a obra: efetivar, prorrogar "
                                   "ou encerrar no prazo"})
        # 1b. A transferência não é mais alerta: vira solicitação sozinha
        #     (`obra_atual.abrir_transferencias`, 20/11/2026).
        # 1c. O ASO ADMISSIONAL QUE NÃO VEIO (21/11/2026). Ele: *"vamos
        #     alertar, só não vai ser obrigatório por enquanto."* Admissão em
        #     andamento cujo início está a 2 dias ou já passou, sem ASO.
        for a_ in s.execute(text("""
            SELECT d.numero, d.colaborador_id, c.nome, d.dados ->> 'data_inicio' AS ini
              FROM dp_solicitacoes d JOIN colaboradores c ON c.id = d.colaborador_id
             WHERE d.tipo IN ('CADASTRO', 'ADMISSAO_PRESTADOR')
               AND d.situacao IN ('ABERTA', 'EM_ANALISE', 'EM_ANDAMENTO')
               AND UPPER(COALESCE(c.vinculo, 'CTPS')) = 'CTPS'
               AND NOT EXISTS (SELECT 1 FROM documentos x
                                WHERE x.colaborador_id = d.colaborador_id
                                  AND x.tipo_codigo = 'ASO')""")).mappings().all():
            try:
                ini = _dt.date.fromisoformat(str(a_["ini"] or "")[:10])
            except ValueError:
                continue
            if (ini - dia).days <= 2:
                achados.append({
                    "tipo": "aso_admissional_faltando",
                    "colaborador_id": a_["colaborador_id"], "quem": a_["nome"],
                    "o_que": (f"{a_['numero']}: começa em {ini:%d/%m/%Y} e o ASO "
                              "admissional não veio (não trava, por enquanto)"),
                    "o_que_fazer": "pedir o exame à obra"})
        # 2. AS FÉRIAS VENCENDO OU VENCIDAS (em dobro — CLT art. 137).
        from app.apps.erp.core import ferias as svc_ferias
        if svc_ferias._tem_controle(s):
            sem_info = 0
            for f in svc_ferias.situacao_dos_periodos(s, hoje=dia):
                if f["estado"] in ("vencendo", "vencida"):
                    achados.append({
                        "tipo": f"ferias_{f['estado']}",
                        "colaborador_id": f["colaborador_id"], "quem": f["pessoa"],
                        "o_que": f["detalhe"] + (" — o que passar é pago em "
                                                 "dobro" if f["estado"] == "vencendo"
                                                 else " — já em dobro"),
                        "o_que_fazer": "programar as férias (tela Férias)"})
                elif f["estado"] == "nao_informado":
                    sem_info += 1
            if sem_info:
                achados.append({
                    "tipo": "ferias_sem_controle", "colaborador_id": 0,
                    "quem": f"{sem_info} pessoa(s) de carteira",
                    "o_que": ("sem a informação de até quando as férias estão "
                              "quitadas — o sistema não consegue dizer se vencem"),
                    "o_que_fazer": "informar na tela Férias › Períodos (ou pedir "
                                   "a lista à contabilidade)"})
        # 3. O DOCUMENTO QUE A PESSOA TEM DE ASSINAR, parado na obra.
        from app.apps.erp.core import termos
        for tm in termos.pendentes(s, None):
            if tm["atrasado"]:
                achados.append({
                    "tipo": "termo_sem_assinatura", "colaborador_id": 0,
                    "quem": tm["pessoa"],
                    "o_que": (f"{tm['numero']} ({tm['titulo']}) está com a obra "
                              f"{tm['obra']} e o prazo venceu em "
                              f"{_dt.date.fromisoformat(tm['prazo']):%d/%m/%Y}"),
                    "o_que_fazer": "cobrar a obra"})
        # 4. A OBRA PEDIU PARA CANCELAR OU CORRIGIR, e o DP ainda não fez.
        for m in s.execute(text("""
            SELECT d.numero, d.colaborador_id, COALESCE(c.nome, d.nome_informado) AS nome,
                   d.dados -> 'mudanca_pedida' AS m
              FROM dp_solicitacoes d LEFT JOIN colaboradores c ON c.id = d.colaborador_id
             WHERE d.dados ? 'mudanca_pedida'
               AND d.situacao IN ('EM_ANDAMENTO', 'ATENDIDA')""")).mappings().all():
            achados.append({
                "tipo": "mudanca_pedida", "colaborador_id": m["colaborador_id"] or 0,
                "quem": m["nome"] or "",
                "o_que": (f"{m['numero']}: quem pediu quer "
                          f"{(m['m'] or {}).get('o_que', 'mudar')} — "
                          f"{(m['m'] or {}).get('texto', '')}"),
                "o_que_fazer": "corrigir ou cancelar o pedido (e avisar a "
                               "contabilidade, se ela já recebeu)"})
        # 5. CORREÇÃO OU CANCELAMENTO SEM A CIÊNCIA DA CONTABILIDADE.
        for e in s.execute(text("""
            SELECT p.numero, p.template, p.situacao, p.colaborador_id, c.nome
              FROM dp_pedidos p LEFT JOIN colaboradores c ON c.id = p.colaborador_id
             WHERE p.template IN ('RETIFICACAO', 'CANCELAMENTO_SOLICITACAO')
               AND p.situacao NOT IN ('CONCLUIDO', 'CANCELADO')""")).mappings().all():
            achados.append({
                "tipo": "correcao_sem_ciencia", "colaborador_id": e["colaborador_id"] or 0,
                "quem": e["nome"] or "",
                "o_que": (f"{e['numero']} ({'cancelamento' if e['template'] == 'CANCELAMENTO_SOLICITACAO' else 'correção'}) "
                          + ("ainda não foi enviado" if e["situacao"] == "RASCUNHO"
                             else "sem a confirmação da contabilidade")),
                "o_que_fazer": "enviar e cobrar a ciência"})
        # 6. O ACIDENTE DE TRABALHO SEM A CONTABILIDADE AVISADA. A CAT tem
        #    prazo de 1 dia útil (Lei 8.213/91, art. 22). (O afastamento do
        #    ponto não é mais alerta: vira solicitação sozinho —
        #    `ponte_do_ponto`.)
        for a_ in s.execute(text("""
            SELECT d.numero, d.colaborador_id, c.nome, d.criado_em
              FROM dp_solicitacoes d JOIN colaboradores c ON c.id = d.colaborador_id
             WHERE d.tipo = 'AFASTAMENTO'
               AND d.situacao IN ('ABERTA', 'EM_ANALISE', 'EM_ANDAMENTO')
               AND d.dados ->> 'afastamento_natureza' = 'ACIDENTE'
               AND NOT EXISTS (SELECT 1 FROM dp_pedidos p
                                WHERE p.solicitacao_id = d.id
                                  AND p.situacao NOT IN ('RASCUNHO', 'CANCELADO'))
            """)).mappings().all():
            achados.append({
                "tipo": "acidente_sem_cat", "colaborador_id": a_["colaborador_id"],
                "quem": a_["nome"],
                "o_que": (f"{a_['numero']}: acidente de trabalho e a contabilidade "
                          "ainda não recebeu o pedido — a CAT tem prazo de 1 dia útil"),
                "o_que_fazer": "atender e enviar hoje"})
    except Exception:
        logger.exception("Agente DP: falha no vigia do coordenador")

    # A rescisão paga em até 10 dias da saída (CLT art. 477).
    try:
        from app.apps.erp.core import desligamento_processo as svc_desl
        import datetime as _dt
        for d in svc_desl.em_andamento(s):
            sol = s.execute(text("SELECT id, numero, situacao, colaborador_id, "
                                 "dados, criado_em FROM dp_solicitacoes "
                                 "WHERE id = :i"), {"i": d["id"]}).mappings().first()
            dados = (sol["dados"] or {}) if sol else {}
            try:
                saida = _dt.date.fromisoformat(str(dados.get("data_saida") or "")[:10])
            except ValueError:
                continue
            if (dia - saida).days <= 10:
                continue
            passos = svc_desl.passos(s, dict(sol))["passos"]
            paga = next((p for p in passos if p["codigo"] == "RESCISAO_PAGA"), None)
            if paga and paga["estado"] not in ("FEITO", "NAO_SE_APLICA"):
                achados.append({
                    "tipo": "rescisao_atrasada",
                    "colaborador_id": d["colaborador_id"] or 0,
                    "quem": d["pessoa"],
                    "o_que": (f"{d['numero']}: saiu em {saida:%d/%m/%Y} e a "
                              "rescisão não está paga — o prazo da lei é de 10 "
                              "dias"),
                    "o_que_fazer": "lançar e pagar a rescisão"})
    except Exception:
        logger.exception("Agente DP: falha ao olhar o prazo das rescisões")

    # Pessoa ativa sem obra: não entra em rateio nem em lista de obra nenhuma.
    for linha in s.execute(text("""
        SELECT id, nome FROM colaboradores
         WHERE situacao = 'ATIVO' AND demissao IS NULL AND obra_id IS NULL
         LIMIT 200""")).mappings().all():
        achados.append({
            "tipo": "ativo_sem_obra", "colaborador_id": linha["id"],
            "quem": linha["nome"],
            "o_que": "ativo e sem obra — pode ser do escritório, ou esquecimento",
            "o_que_fazer": "conferir a obra do cadastro"})
    return achados


# ===========================================================================
# R7 · RELATOR
# ===========================================================================
def relatorio(s: Session, *, dias: int = 1,
              usuario: Optional[Usuario] = None) -> dict[str, Any]:
    """O resumo em português. Cada linha diz o que fazer, não um número solto."""
    pedidos = svc_ct.listar(s, situacao="ABERTOS")
    atrasados = [p for p in pedidos if p["atrasado"]]
    divergentes = [p for p in pedidos if p["situacao"] == "DIVERGENTE"]
    fila = svc_pessoas.fila_do_cadastro(s)
    pendencias = vigia(s, usuario=usuario)
    linhas = []
    if atrasados:
        linhas.append(
            f"{len(atrasados)} pedido(s) à contabilidade atrasado(s): "
            + "; ".join(f"{p['numero']} ({p['colaborador_nome']}, "
                        f"{p['dias_atraso']}d)" for p in atrasados[:10]))
    if divergentes:
        linhas.append(
            f"{len(divergentes)} retorno(s) com dado diferente do cadastro — "
            "ninguém pode concluir até alguém olhar: "
            + "; ".join(p["numero"] for p in divergentes[:10]))
    if fila:
        linhas.append(f"{len(fila)} cadastro(s) parado(s) em alguma etapa")
    if pendencias:
        linhas.append(f"{len(pendencias)} pendência(s) no cadastro "
                      "(papel que falta, admissão sem registro, ativo sem obra)")
    if not linhas:
        linhas.append("nada atrasado e nada parado.")
    return {"linhas": linhas, "atrasados": atrasados[:50],
            "divergentes": divergentes[:50], "fila": fila[:50],
            "pendencias": pendencias[:100]}


# ===========================================================================
# O BOTÃO (e, mais tarde, a rotina diária)
# ===========================================================================
def rodar(s: Session, usuario: Optional[Usuario] = None) -> dict[str, Any]:
    """Roda o que está ligado. Nada ligado, nada feito — e diz isso.

    Hoje é chamado por um botão na tela. Quando virar rotina diária, é esta
    mesma função: ela já é segura para rodar duas vezes (a sugestão não
    duplica, a cobrança respeita o teto e o prazo).
    """
    feito: dict[str, Any] = {}
    # A CAIXA VEM PRIMEIRO, de propósito: o retorno que chegou hoje tem de ser
    # casado ANTES de a cobrança olhar os prazos — senão o agente cobra um
    # pedido que já foi respondido, e cobrar quem já respondeu queima a
    # relação com a contabilidade.
    feito["caixa"] = rodar_caixa(s, usuario)
    feito["cobranca"] = rodar_cobranca(s, usuario)
    if modo(s, "vigia") != "DESLIGADA":
        achados = vigia(s, usuario=usuario)
        quantos = 0
        for a in achados:
            if sugerir(s, rotina="vigia", alvo_tipo="colaborador",
                       alvo_id=a["colaborador_id"], acao=a["tipo"],
                       explicacao=f"{a['quem']}: {a['o_que']}",
                       dados={"o_que_fazer": a["o_que_fazer"]}):
                quantos += 1
        _carimbar(s, "vigia")
        feito["vigia"] = {"achou": len(achados), "avisou": quantos}
    if modo(s, "relatorio") != "DESLIGADA":
        feito["relatorio"] = relatorio(s, usuario=usuario)
        _carimbar(s, "relatorio")
    if modo(s, "ajuste_crivel") != "DESLIGADA":
        try:
            from app.apps.ponto import db as ponto_db
            from app.apps.ponto.core import agente_ajustes
            with ponto_db.conexao() as conn:
                r = agente_ajustes.aprovar_criveis(
                    conn, so_sugerir=(modo(s, "ajuste_crivel") == "SUGERE"))
            feito["ajustes"] = {k: v for k, v in r.items() if k != "itens"}
        except Exception:  # noqa: BLE001 — o ponto fora do ar não derruba o resto
            logger.warning("Agente: os ajustes críveis falharam", exc_info=True)
    ligadas = [c for c in ROTINAS if modo(s, c) != "DESLIGADA"]
    feito["rotinas_ligadas"] = ligadas
    if not ligadas:
        feito["aviso"] = ("Nenhuma rotina do agente está ligada — ele não fez "
                          "nada, e é assim que ele nasce.")
    return feito


# ---------------------------------------------------------------------------
# A RODADA DIÁRIA, SOZINHA (20/11/2026). Ele: *"Vamos botar para funcionar."*
# Na primeira requisição do ERP de cada dia, a rodada ia para a FILA de
# trabalhos (não roda dentro da requisição de ninguém). Roda só o que está
# ligado na tela do agente.
#
# ⚑ 26/11/2026 — O RELÓGIO QUE FOGE DA BATIDA DO PONTO. Ele: *"a leitura dos
# e-mails (…) de hora em hora, mas sempre protegendo o horário de batida do
# ponto (…) 7 horas, meio-dia, 13 horas, 16 horas ou 17 horas. (…) qualquer
# rotina que exija processamento (…) se abstenha desses horários (…) nos dias
# úteis (…) não precisa no final de semana."*
#
# · A CAIXA (ler e-mail → casar → conferir o retorno → concluir) roda nos
#   HORARIOS_DA_CAIXA, só de segunda a sexta. É leve: uma conexão ao e-mail e
#   só baixa o que é novo.
# · A RODADA DIÁRIA (obra atual, ponte do ponto, cobrança, vigia) deixou de
#   rodar "no primeiro acesso" — que caía justo às 7h, na batida — e passa a
#   rodar a partir de INICIO_DA_RODADA_DIARIA, nunca dentro de uma JANELA de
#   batida.
# · Quem dispara é o RELÓGIO da linha de trabalho em segundo plano
#   (`tarefas.registrar_relogio`), que acorda a cada poucos segundos — não
#   depende de alguém abrir tela. O primeiro acesso ao ERP depois de o serviço
#   reiniciar é o que liga essa linha.
# ---------------------------------------------------------------------------
FUSO = "America/Fortaleza"
BATIDAS = ((7, 0), (12, 0), (13, 0), (16, 0), (17, 0))
MARGEM_DA_BATIDA_MIN = 20            # 20 min antes e depois de cada batida
HORARIOS_DA_CAIXA = ((8, 30), (9, 30), (10, 30), (11, 30),
                     (14, 30), (15, 30), (18, 30))
INICIO_DA_RODADA_DIARIA = (8, 30)
_PARAMETRO_DA_RODADA = "agente_dp.rodada_em"
_PARAMETRO_DA_CAIXA = "agente_dp.caixa_em"
_rodada: dict[str, Optional[str]] = {"dia": None, "caixa": None, "ajustes": None}


def agora_local() -> datetime:
    from zoneinfo import ZoneInfo
    return datetime.now(ZoneInfo(FUSO))


def em_janela_de_batida(agora: Optional[datetime] = None) -> bool:
    """Perto de uma batida do ponto? Então nada de processamento pesado."""
    agora = agora or agora_local()
    m = agora.hour * 60 + agora.minute
    return any(abs(m - (h * 60 + mi)) < MARGEM_DA_BATIDA_MIN for h, mi in BATIDAS)


def vez_da_caixa(agora: Optional[datetime] = None) -> Optional[str]:
    """A marca ("AAAA-MM-DD HH:MM") do horário da caixa que está valendo agora,
    ou None. Fim de semana: None. Um horário vale por 50 minutos — se o serviço
    estava reiniciando na hora cheia, ele ainda pega a vez."""
    agora = agora or agora_local()
    if agora.weekday() >= 5 or em_janela_de_batida(agora):
        return None
    m = agora.hour * 60 + agora.minute
    for h, mi in reversed(HORARIOS_DA_CAIXA):
        if 0 <= m - (h * 60 + mi) < 50:
            return f"{agora.date().isoformat()} {h:02d}:{mi:02d}"
    return None


def precisa_da_rodada(agora: Optional[datetime] = None) -> bool:
    agora = agora or agora_local()
    if _rodada["dia"] == agora.date().isoformat():
        return False
    if (agora.hour, agora.minute) < INICIO_DA_RODADA_DIARIA:
        return False
    return not em_janela_de_batida(agora)


def rodada_do_dia_se_preciso(s: Session) -> bool:
    """Enfileira a rodada do dia, uma vez. Nunca levanta. Devolve se enfileirou."""
    hoje = agora_local().date().isoformat()
    if _rodada["dia"] == hoje:
        return False
    try:
        ja = s.execute(text("SELECT valor FROM parametros WHERE chave = :c"),
                       {"c": _PARAMETRO_DA_RODADA}).scalar()
        _rodada["dia"] = hoje
        if str(ja or "") == hoje:
            return False
        s.execute(text("""
            INSERT INTO parametros (chave, valor) VALUES (:c, :v)
            ON CONFLICT (chave) DO UPDATE SET valor = :v, atualizado_em = now()"""),
            {"c": _PARAMETRO_DA_RODADA, "v": hoje})
        from app.apps.erp.core.comum import tarefas
        tarefas.enfileirar_unico(s, "agente_dp_dia", {},
                                 rotulo="Rodada diária do agente de DP",
                                 frescor_minutos=60 * 12)
        s.commit()
        return True
    except Exception:  # noqa: BLE001 — rotina de fundo não derruba a tela
        logger.warning("Agente DP: a rodada do dia não foi enfileirada", exc_info=True)
        return False


def caixa_da_hora_se_preciso(s: Session, agora: Optional[datetime] = None) -> bool:
    """Enfileira a leitura da caixa do horário, uma vez. Nunca levanta."""
    vez = vez_da_caixa(agora)
    if vez is None or _rodada["caixa"] == vez:
        return False
    try:
        _rodada["caixa"] = vez
        if modo(s, "caixa") == "DESLIGADA":
            return False
        ja = s.execute(text("SELECT valor FROM parametros WHERE chave = :c"),
                       {"c": _PARAMETRO_DA_CAIXA}).scalar()
        if str(ja or "") == vez:
            return False
        s.execute(text("""
            INSERT INTO parametros (chave, valor) VALUES (:c, :v)
            ON CONFLICT (chave) DO UPDATE SET valor = :v, atualizado_em = now()"""),
            {"c": _PARAMETRO_DA_CAIXA, "v": vez})
        from app.apps.erp.core.comum import tarefas
        tarefas.enfileirar_unico(s, "agente_dp_caixa", {},
                                 rotulo=f"Leitura da caixa do DP ({vez[-5:]})",
                                 frescor_minutos=20)
        s.commit()
        return True
    except Exception:  # noqa: BLE001
        logger.warning("Agente DP: a leitura da caixa não foi enfileirada", exc_info=True)
        return False


_PARAMETRO_DOS_AJUSTES = "agente_dp.ajustes_em"


def ajustes_da_hora_se_preciso(s: Session, agora: Optional[datetime] = None) -> bool:
    """Enfileira a aprovação dos ajustes críveis do horário, uma vez (mesmos
    horários da caixa: dias úteis, fora das batidas). Nunca levanta."""
    vez = vez_da_caixa(agora)
    if vez is None or _rodada.get("ajustes") == vez:
        return False
    try:
        _rodada["ajustes"] = vez
        if modo(s, "ajuste_crivel") == "DESLIGADA":
            return False
        ja = s.execute(text("SELECT valor FROM parametros WHERE chave = :c"),
                       {"c": _PARAMETRO_DOS_AJUSTES}).scalar()
        if str(ja or "") == vez:
            return False
        s.execute(text("""
            INSERT INTO parametros (chave, valor) VALUES (:c, :v)
            ON CONFLICT (chave) DO UPDATE SET valor = :v, atualizado_em = now()"""),
            {"c": _PARAMETRO_DOS_AJUSTES, "v": vez})
        from app.apps.erp.core.comum import tarefas
        tarefas.enfileirar_unico(s, "agente_ponto_ajustes", {},
                                 rotulo=f"Ajustes de batida críveis ({vez[-5:]})",
                                 frescor_minutos=20)
        s.commit()
        return True
    except Exception:  # noqa: BLE001
        logger.warning("Agente: os ajustes críveis não foram enfileirados", exc_info=True)
        return False


def tique_do_relogio() -> None:
    """Chamado pela linha de trabalho em segundo plano, uma vez por minuto."""
    from app.apps.erp.db.database import get_session
    agora = agora_local()
    vez = vez_da_caixa(agora)
    if not precisa_da_rodada(agora) and vez in (None, _rodada["caixa"]) \
            and vez == _rodada.get("ajustes"):
        return
    with get_session() as s:
        if precisa_da_rodada(agora):
            rodada_do_dia_se_preciso(s)
        caixa_da_hora_se_preciso(s, agora)
        ajustes_da_hora_se_preciso(s, agora)


def _carimbar(s: Session, chave: str) -> None:
    s.execute(text("UPDATE dp_agente_rotinas SET rodou_em = now() "
                   "WHERE chave = :c"), {"c": chave})
