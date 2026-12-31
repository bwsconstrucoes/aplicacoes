"""Os alertas de cada pedido da fila do DP — o que está crítico, o que está
atrasado e o que só anda com uma pessoa mexendo.

⚑ 10/12/2026 — ele: *"a gente precisa visualmente enxergar o que é que está
crítico, né? O que é urgente, o que é que precisa de repente uma ação humana
para resolver a pendência."* E: juntar o quadro azul "desligamentos em
andamento" (que ficava em cima, repetindo a lista) DENTRO da lista de baixo.

Por isso esta conta mora aqui, e não na tela: a mesma regra vale para a fila,
para o agente e para o assistente de perguntas, e ela tem teste.

Os níveis:
  · CRITICO  — vermelho. Prazo legal vencido, e-mail que não saiu, a
               contabilidade que não responde nem cobrada, a SP cancelada.
  · ATENCAO  — âmbar. Algo passou do prazo, mas o sistema (ou o agente) ainda
               está cuidando: cobrança feita, obra com o papel.
  · OK       — verde. Pronto para encerrar.

E a marca `humano`: o processo NÃO anda sozinho — alguém do DP precisa fazer
algo (validar, confirmar, ligar, reenviar). É a resposta para "o que é meu?".

⚑ CUSTO, contado: os passos de cada pedido EM ANDAMENTO (as mesmas consultas
que o quadro de cima já fazia para os desligamentos, agora também para os
outros processos — de 3 a 6 idas ao banco por pedido em andamento) e UMA
consulta para todos os pedidos à contabilidade da fila. Pedido aberto ainda
não atendido e pedido encerrado não custam nada além da lista.
"""
from __future__ import annotations

from datetime import date, timedelta
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

CRITICO, ATENCAO, OK = "CRITICO", "ATENCAO", "OK"
_PESO = {CRITICO: 3, ATENCAO: 2, OK: 1}
_FEITO = ("FEITO", "NAO_SE_APLICA")

# Prazo legal para pagar a rescisão: 10 dias corridos do fim do contrato
# (CLT art. 477, § 6º). Passou, a multa do § 8º é de um salário.
PRAZO_RESCISAO_DIAS = 10
# Pedido esperando o DP atender: depois de tanto, atenção; depois de tanto, crítico.
PARADA_ATENCAO, PARADA_CRITICA = 3, 7


def _alerta(nivel: str, texto: str, humano: bool = False, dica: str = "") -> dict:
    return {"nivel": nivel, "texto": texto, "humano": humano, "dica": dica}


def _data(v: Any) -> Optional[date]:
    if not v:
        return None
    if isinstance(v, date):
        return v
    try:
        return date.fromisoformat(str(v)[:10])
    except ValueError:
        return None


def processo(s: Session, sol: dict[str, Any]) -> Optional[dict[str, Any]]:
    """Os passos do pedido em andamento — a mesma escolha que `ler` faz."""
    from app.apps.erp.core import admissao_processo as adm
    from app.apps.erp.core import contabil_processo as ctb
    from app.apps.erp.core import desligamento_processo as desl
    dados = sol.get("dados") or {}
    if sol["tipo"] == "DESLIGAMENTO" and (
            sol["situacao"] == desl.EM_ANDAMENTO or dados.get("processo_desligamento")):
        est = desl.passos(s, sol)
    elif adm.e_processo(sol["tipo"]) and (
            sol["situacao"] == adm.EM_ANDAMENTO or dados.get("processo_admissao")):
        est = adm.passos(s, sol)
    elif ctb.e_processo(sol["tipo"]) and (
            sol["situacao"] == ctb.EM_ANDAMENTO or dados.get("processo_contabil")):
        est = ctb.passos(s, sol)
    else:
        est = None
    extras = ctb.passos_extras(s, int(sol["id"]))
    if extras:
        est = dict(est or {"passos": [], "pode_encerrar": False})
        est["passos"] = list(est["passos"]) + extras
        abertos = [x for x in est["passos"] if x["estado"] not in _FEITO]
        est["total"] = len([x for x in est["passos"] if not x.get("opcional")])
        est["cumpridos"] = sum(1 for x in est["passos"]
                               if x["estado"] in _FEITO and not x.get("opcional"))
        est["proximo"] = abertos[0]["rotulo"] if abertos else ""
        est["pode_encerrar"] = bool(est.get("pode_encerrar")) and not any(
            x in abertos for x in extras)
    return est


def _pedidos_a_contabilidade(s: Session, sol_ids: list[int],
                             ped_ids: list[int]) -> dict[int, list[dict]]:
    """Os e-mails à contabilidade ainda abertos, com o último envio de cada um.
    Uma consulta para a fila inteira."""
    if not sol_ids and not ped_ids:
        return {}
    linhas = s.execute(text("""
        SELECT p.id, p.numero, p.solicitacao_id, p.situacao, p.prazo,
               p.cobrancas, p.escalado_em, p.divergencias,
               COALESCE(substring(p.assunto from '\\[((SDP|CT)-[0-9]{4,6}(/[0-9]{1,2})?)\\]'),
                        p.numero) AS marca,
               (SELECT e.situacao FROM envios_email e
                 WHERE e.entidade_tipo = 'dp_pedido' AND e.entidade_id = p.id
                 ORDER BY e.criado_em DESC, e.id DESC LIMIT 1) AS ultimo_envio
          FROM dp_pedidos p
         WHERE p.situacao NOT IN ('CANCELADO', 'CONCLUIDO')
           AND (p.solicitacao_id = ANY(:s) OR p.id = ANY(:p))"""),
        {"s": sol_ids or [0], "p": ped_ids or [0]}).mappings().all()
    return {int(l["id"]): dict(l) for l in linhas}


ROTULO_DO_CAMPO = {"nome": "nome", "cpf": "CPF", "admissao": "admissão",
                   "data_saida": "data de saída", "cargo": "cargo",
                   "salario": "salário"}


def _br(v: Any) -> str:
    t = str(v or "")
    return " ou ".join(f"{x[8:10]}/{x[5:7]}/{x[0:4]}"
                       if len(x) == 10 and x[4] == "-" and x[7] == "-" else x
                       for x in t.split(" ou "))


def o_que_divergiu(divergencias: Any) -> str:
    """'data de saída — no cadastro 06/01/2027, no documento 25/12/2026'."""
    partes = []
    for d in divergencias or []:
        partes.append(f"{ROTULO_DO_CAMPO.get(d.get('campo'), d.get('campo'))} — "
                      f"no cadastro {_br(d.get('no_erp'))}, "
                      f"no documento {_br(d.get('no_documento'))}")
    return "; ".join(partes)


def _do_pedido(p: dict[str, Any], hoje: date) -> list[dict]:
    """O que um e-mail à contabilidade em aberto pede de nós."""
    marca = p["marca"] or p["numero"]
    sai: list[dict] = []
    if p.get("ultimo_envio") == "FALHOU":
        sai.append(_alerta(CRITICO, f"e-mail {marca} não saiu", True,
                           "abra o pedido e reenvie — a contabilidade não recebeu"))
    if p["situacao"] == "DIVERGENTE":
        # ⚑ 17/12/2026 — DIZER O QUÊ. Ele: *"SDP número tal voltou diferente
        # do cadastro. Aí não dá para entender."* O de/para já estava guardado
        # no pedido; só não aparecia.
        sai.append(_alerta(CRITICO, f"{marca} voltou diferente do cadastro"
                           + (": " + o_que_divergiu(p.get("divergencias"))
                              if p.get("divergencias") else ""), True,
                           "abra o e-mail na SDP: corrija o cadastro e anexe de "
                           "novo, ou aceite a diferença com o motivo"))
    elif p["situacao"] == "RESPONDIDO":
        sai.append(_alerta(ATENCAO, f"contabilidade respondeu ({marca}) — conferir",
                           True, "abra, confira o documento e conclua"))
    elif p["situacao"] in ("ENVIADO", "COBRADO"):
        prazo = _data(p.get("prazo"))
        cob = int(p.get("cobrancas") or 0)
        if p.get("escalado_em"):
            sai.append(_alerta(CRITICO, f"contabilidade não responde ({marca}, "
                               f"cobrada {cob}x)", True,
                               "o agente parou de cobrar — é hora de ligar"))
        elif prazo and prazo < hoje:
            atraso = (hoje - prazo).days
            if cob >= 2:
                sai.append(_alerta(CRITICO, f"contabilidade sem retorno há {atraso} "
                                   f"dia(s), cobrada {cob}x", True,
                                   "a cobrança por e-mail não está resolvendo"))
            else:
                sai.append(_alerta(ATENCAO, f"contabilidade passou do prazo "
                                   f"({atraso} dia(s))"
                                   + (f", cobrada {cob}x" if cob else ""),
                                   False, "o agente cobra sozinho"))
    return sai


def _dos_passos(sol: dict[str, Any], est: dict[str, Any], hoje: date) -> list[dict]:
    sai: list[dict] = []
    for x in est.get("passos") or []:
        if x["estado"] in _FEITO:
            continue
        cod = x["codigo"]
        curto = x["rotulo"]
        if x.get("a_validar") or x.get("termo_a_validar"):
            sai.append(_alerta(ATENCAO, f"{curto}: chegou — validar", True,
                               "abra e confira o documento que voltou"))
        if cod in ("RESCISAO_PAGA", "MULTA_PAGA") and "foi " in (x.get("detalhe") or "") \
                and "ligue o lançamento novo" in (x.get("detalhe") or ""):
            sai.append(_alerta(CRITICO, f"SP de {('rescisão' if cod == 'RESCISAO_PAGA' else 'multa')} "
                               "cancelada", True, "ligue o lançamento novo"))
        if cod == "FALTAS" and x.get("na_janela"):
            # a segunda etapa do desligamento (10/12/2026)
            if x.get("atrasado"):
                sai.append(_alerta(CRITICO, "faltas e documentação rescisória não pedidas",
                                   True, "o último dia chegou — confirme as faltas e envie"))
            else:
                sai.append(_alerta(ATENCAO, "confirmar faltas e pedir a rescisão", True,
                                   "o agente já levantou as faltas no ponto"))
            continue
        if not x.get("atrasado"):
            continue
        if cod == "CONTINUIDADE":
            sai.append(_alerta(CRITICO, "confirmar se continua como prestador", True,
                               "até confirmar, a pessoa segue de carteira no cadastro"))
        elif cod == "DOCUMENTACAO":
            # O prazo da contabilidade é dito pelo próprio e-mail (`_do_pedido`),
            # com a conta de cobranças — repetir aqui seria a mesma coisa duas vezes.
            continue
        elif cod == "ASSINADA":
            cob = int(((x.get("devolucao") or {}).get("cobrancas")) or 0)
            if cob >= 2:
                sai.append(_alerta(CRITICO, f"obra não devolveu a rescisão assinada "
                                   f"(cobrada {cob}x)", True, "ligue para a obra"))
            else:
                sai.append(_alerta(ATENCAO, "obra atrasada com a rescisão assinada",
                                   False, "o agente cobra a obra"))
        elif cod == "AVISO":
            sai.append(_alerta(ATENCAO, "assinatura do aviso atrasada", False,
                               "o documento está com a obra"))
        else:
            sai.append(_alerta(ATENCAO, f"{curto}: atrasado"))
    return sai


def _prazo_da_rescisao(sol: dict[str, Any], est: dict[str, Any],
                       hoje: date) -> list[dict]:
    """O prazo legal de pagar a rescisão — o alerta que mais custa dinheiro."""
    if sol["tipo"] != "DESLIGAMENTO":
        return []
    resc = next((x for x in est.get("passos") or [] if x["codigo"] == "RESCISAO_PAGA"),
                None)
    if resc is None or resc["estado"] in _FEITO:
        return []
    dados = sol.get("dados") or {}
    base = _data(dados.get("ultimo_dia")) or _data(dados.get("data_saida"))
    if base is None:
        return []
    limite = base + timedelta(days=PRAZO_RESCISAO_DIAS)
    falta = (limite - hoje).days
    if falta < 0:
        return [_alerta(CRITICO, f"prazo legal da rescisão vencido há {-falta} dia(s)",
                        True, f"venceu em {limite:%d/%m/%Y} — 10 dias após o último dia")]
    if falta <= 3:
        return [_alerta(ATENCAO, ("rescisão vence hoje" if falta == 0 else
                                  f"rescisão vence em {falta} dia(s)"), True,
                        f"pagar até {limite:%d/%m/%Y}")]
    return []


# ---------------------------------------------------------------------------
# ⚑ AS COLUNAS DO QUADRO (24/12/2026) — com quem está a bola. É a "fase" do
# Pipefy, mas LIDA, não arrastada: o pedido muda de coluna sozinho quando o
# sistema enxerga o que aconteceu (o e-mail saiu, a contabilidade devolveu, a
# obra assinou). Ver `pessoal_solicitacoes.ASSUNTOS` para as abas.
# ---------------------------------------------------------------------------
COLUNAS_DO_QUADRO = (
    ("A_ATENDER", "A atender", "chegou e ninguém mexeu"),
    ("DP", "Com o DP", "o próximo passo é do DP"),
    ("OBRA", "Esperando a obra", "assinatura ou documento com a obra"),
    ("CONTABILIDADE", "Esperando a contabilidade", "e-mail enviado, esperando a volta"),
    ("CONCLUIDA", "Concluídas", "fechadas nos últimos 15 dias"),
)


def coluna_do_quadro(situacao: str, est: Optional[dict[str, Any]]) -> str:
    """Em que coluna o pedido cai, pelo próximo passo que falta."""
    if situacao in ("ABERTA", "EM_ANALISE"):
        return "A_ATENDER"
    if situacao != "EM_ANDAMENTO":
        return "CONCLUIDA"
    if not est or est.get("pode_encerrar"):
        return "DP"
    proximo = next((p for p in est.get("passos") or []
                    if p.get("estado") not in _FEITO and not p.get("opcional")), None)
    if proximo is None or proximo.get("estado") != "AGUARDANDO":
        return "DP"
    quem = str(proximo.get("quem") or "").lower()
    pedido = proximo.get("pedido") or {}
    if "contabilidade" in quem or pedido.get("situacao") in ("ENVIADO", "COBRADO"):
        return "CONTABILIDADE"
    if "obra" in quem:
        return "OBRA"
    return "DP"


def da_fila(s: Session, fila: list[dict[str, Any]],
            linhas: dict[int, dict[str, Any]]) -> None:
    """Acrescenta a cada pedido da fila: `andamento` e `alertas` e `gravidade`.

    `linhas` traz o que a lista leu do banco (`dados`, `colaborador_id`,
    `atendido_em`…), indexado pelo id — para não ler de novo.
    """
    hoje = date.today()
    estados: dict[int, dict] = {}
    for x in fila:
        if x["situacao"] != "EM_ANDAMENTO":
            continue
        l = linhas[x["id"]]
        sol = {"id": x["id"], "numero": x["numero"], "tipo": x["tipo"],
               "situacao": x["situacao"], "colaborador_id": l.get("colaborador_id"),
               "obra_id": l.get("obra_id"),
               "dados": l.get("dados_do_pedido") or {}, "criado_em": l["criado_em"],
               "atendido_em": l.get("atendido_em")}
        est = processo(s, sol)
        if est is not None:
            estados[x["id"]] = (sol, est)

    ped_ids = [int(p["pedido"]["id"]) for _, est in estados.values()
               for p in est.get("passos") or [] if (p.get("pedido") or {}).get("id")]
    pedidos = _pedidos_a_contabilidade(s, [x["id"] for x in fila
                                           if x["situacao"] == "EM_ANDAMENTO"], ped_ids)
    por_sol: dict[int, list[dict]] = {}
    ligados = {int(p["pedido"]["id"]): sid for sid, (_, est) in estados.items()
               for p in est.get("passos") or [] if (p.get("pedido") or {}).get("id")}
    for pid, p in pedidos.items():
        sid = p.get("solicitacao_id") or ligados.get(pid)
        if sid:
            por_sol.setdefault(int(sid), []).append(p)

    for x in fila:
        alertas: list[dict] = []
        x["andamento"] = None
        if x["id"] in estados:
            sol, est = estados[x["id"]]
            x["andamento"] = {"cumpridos": est.get("cumpridos", 0),
                              "total": est.get("total", 0),
                              "proximo": est.get("proximo") or "",
                              "pode_encerrar": bool(est.get("pode_encerrar"))}
            alertas += _prazo_da_rescisao(sol, est, hoje)
            alertas += _dos_passos(sol, est, hoje)
            for p in por_sol.get(x["id"], []):
                alertas += _do_pedido(p, hoje)
            if est.get("pode_encerrar"):
                alertas.append(_alerta(OK, "pronto para encerrar", True,
                                       "todos os passos cumpridos"))
        elif x["situacao"] in ("ABERTA", "EM_ANALISE"):
            # ⚑ 11/12/2026: a pessoa voltou e o ponto continua recusando —
            # a volta foi pedida, mas uma trava (o ASO de retorno) a segurou.
            travado = (linhas.get(x["id"], {}).get("dados_do_pedido") or {}
                       ).get("retorno_travado")
            if x.get("tipo") == "RETORNO_AFASTAMENTO" and travado:
                alertas.append(_alerta(CRITICO, "voltou, mas o ponto está travado",
                                       True, str(travado)))
            dias = (hoje - _data(x["criado_em"])).days if x.get("criado_em") else 0
            if dias > PARADA_CRITICA:
                alertas.append(_alerta(CRITICO, f"esperando o DP há {dias} dias", True))
            elif dias > PARADA_ATENCAO:
                alertas.append(_alerta(ATENCAO, f"esperando o DP há {dias} dias", True))
        x["coluna"] = coluna_do_quadro(
            x["situacao"], estados[x["id"]][1] if x["id"] in estados else None)
        alertas.sort(key=lambda a: -_PESO[a["nivel"]])
        x["alertas"] = alertas
        x["gravidade"] = max((_PESO[a["nivel"]] for a in alertas
                              if a["nivel"] != OK), default=0)
        x["precisa_de_alguem"] = any(a["humano"] for a in alertas)
