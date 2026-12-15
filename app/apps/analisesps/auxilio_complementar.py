# -*- coding: utf-8 -*-
"""
A COMPLEMENTAR DO AUXÍLIO — alimentação e transporte de um mês já pago: só quem
FALTOU, ou a diferença (09/12/2026).

O dono, ao gerar o transporte de 11/2026 só da LC depois de já ter gerado todas as
empresas juntas: *"mesmo marcando a caixinha para gerar com os avisos, ele não está
gerando (…) entraram outras pessoas, novas pessoas foram cadastradas (…) Eu tenho
que (…) selecionar as pessoas que é para ir e tenho que fazer gerar o arquivo. Porque
ele é para fazer a crítica, mas se eu quiser gerar, mesmo com a crítica, eu tenho que
poder gerar."*

⚠️ A TRAVA ESTAVA CERTA, o que faltava era a saída. O auxílio é UM por mês: gerar de
novo (junto, ou só uma empresa depois do junto) refaz o fechamento com TODO MUNDO e
pagaria outra vez quem já estava no arquivo de antes. "Gerar mesmo com os avisos" não
passa por isso de propósito. A saída é a mesma das diárias e da folha: a COMPLEMENTAR
— a conta de hoje × o que foi pago, e o arquivo só da diferença.

  · O PAGO é a soma, por CPF, do FECHAMENTO de cada geração da verba no MÊS (qualquer
    pagamento — quinzena ou fim de mês —, junto ou por empresa, e as complementares
    já feitas: `transporte_c1`, `transporte_c2`…).
  · O NOVO é a conta de hoje da tela do auxílio (`folha_auxilio.calcular`) — de quem
    tem valor, marcado ou não na tela.
  · Quem não foi pago antes (a pessoa nova) vem em "Não foi pago antes", DESMARCADO:
    marca-se quem é para ir. A diferença de quem já recebeu vem em "A receber",
    marcada. O pago a mais vai para "a descontar".

É a parte comum das complementares (`folha_complementar`), como na das diárias
(`diaristas_complementar`); a verba é própria (`transporte_c1`, com a empresa quando
escolhida: `transporte_c1.<cnpj>`), com a natureza e a carteira do BeeVale da verba
de origem.
"""
from __future__ import annotations

import logging
import re
from decimal import Decimal

from . import folha_complementar as fcomp

logger = logging.getLogger("analisesps.auxilio_complementar")

_COMPLEMENTAR = re.compile(r"(alimentacao|transporte)_c(\d+)")
CHAVE_DA_SELECAO = "auxilio.complementar.{tipo}.{ano}-{mes:02d}-{empresa}"


def numero(verba) -> int:
    from . import empresa_da_folha
    achado = _COMPLEMENTAR.fullmatch(empresa_da_folha.separar(verba)[0])
    return int(achado.group(2)) if achado else 0


def e_do_auxilio(verba, tipo: str) -> bool:
    """A verba é um pagamento deste auxílio: o normal ou uma complementar, de todas
    as empresas ou de uma."""
    from . import empresa_da_folha
    base = empresa_da_folha.separar(verba)[0]
    achado = _COMPLEMENTAR.fullmatch(base)
    return base == tipo or bool(achado and achado.group(1) == tipo)


def pagamentos_feitos(tipo: str, ano: int, mes: int) -> list:
    """As gerações deste auxílio no mês, mais antiga primeiro — de QUALQUER
    pagamento (o auxílio é um por mês). Uma verba gerada duas vezes conta UMA."""
    from . import folha_geracao as geracao, folha_pagamento as fp
    vistas, saida = set(), []
    for g in reversed(fp.log(teto=400, ano=int(ano), mes=int(mes))):
        if g["destino"] != fp.ANALISE:
            continue
        for verba in (g["verbas"] or "").split("+"):
            verba = verba.strip().lower()
            if verba and e_do_auxilio(verba, tipo) and (verba, g["tipo"]) not in vistas:
                vistas.add((verba, g["tipo"]))
                saida.append({"verba": verba, "tipo": g["tipo"],
                              "rotulo": geracao.rotulo_da_verba(verba),
                              "criado_em": g["criado_em"],
                              "criado_por": g.get("criado_por") or "",
                              "total": g["total"], "pessoas": g.get("pessoas") or 0})
    return saida


def pago_por_cpf(ano: int, mes: int, pagamentos: list) -> dict:
    """`{cpf: {"valor", "nome"}}` — cada pagamento pelo fechamento DO PAGAMENTO DELE
    (quinzena ou fim de mês)."""
    saida: dict = {}
    for p in pagamentos:
        for cpf, dado in fcomp.pago_por_cpf(ano, mes, p["tipo"], [p]).items():
            atual = saida.setdefault(cpf, {"valor": Decimal("0.00"), "nome": dado["nome"]})
            atual["valor"] += dado["valor"]
    return saida


def proxima_verba(tipo: str, pagamentos: list, empresa: str = "") -> str:
    from . import empresa_da_folha
    n = max([numero(p["verba"]) for p in pagamentos] or [0])
    return empresa_da_folha.verba_da_empresa(f"{tipo}_c{n + 1}", empresa)


def _chave_da_selecao(tipo, ano, mes, empresa) -> str:
    return CHAVE_DA_SELECAO.format(tipo=tipo, ano=int(ano), mes=int(mes),
                                   empresa=empresa or "todas")


def selecao(tipo, ano, mes, empresa="") -> dict:
    dado = fcomp._ler_meta(_chave_da_selecao(tipo, ano, mes, empresa))
    return dado if isinstance(dado, dict) else {}


def salvar_selecao(tipo, ano, mes, decisoes, empresa: str = "", quem: str = "") -> dict:
    from . import empresa_da_folha
    empresa = empresa_da_folha.normalizar(empresa)
    atual = selecao(tipo, ano, mes, empresa)
    for d in decisoes or []:
        cpf = "".join(c for c in str((d or {}).get("cpf") or "") if c.isdigit())
        if len(cpf) == 11:
            atual[cpf] = bool(d.get("pagar"))
    fcomp._gravar_meta(_chave_da_selecao(tipo, ano, mes, empresa), atual)
    return {"salvas": len(decisoes or [])}


def _novas(calculado: dict) -> tuple:
    """(pessoas no formato de `folha_complementar.comparar`, ajustes com o motivo de
    quem está desmarcado na tela do auxílio)."""
    from . import folha_auxilio
    novas, ajustes = [], {}
    for p in calculado.get("pessoas") or []:
        if not p.get("valor") or p["valor"] <= 0:
            continue
        novas.append({"cpf": p["cpf"], "nome": p.get("nome") or "", "valor": p["valor"],
                      "por_obra": [{"obra": x["obra"], "dias": int(p.get("dias") or 0),
                                    "valor": x["valor"], "origem": p.get("obra_de_onde") or ""}
                                   for x in folha_auxilio.partes_por_obra(p) if x.get("obra")]})
        if not p.get("pagar"):
            ajustes[p["cpf"]] = {"fora": True,
                                 "motivo": "; ".join(p.get("motivos") or []) or
                                 "desmarcado na tela do auxílio"}
    return novas, ajustes


def montar(tipo: str, ano: int, mes: int, empresa: str = "") -> dict:
    """Tudo o que a tela, o relatório e o arquivo precisam."""
    from . import empresa_da_folha, folha_auxilio
    if tipo not in folha_auxilio.TIPOS:
        raise fcomp.ErroDaComplementar(f'auxílio "{tipo}" não reconhecido.')
    ano, mes = int(ano), int(mes)
    empresa = empresa_da_folha.normalizar(empresa)
    pagamentos = pagamentos_feitos(tipo, ano, mes)
    verba = proxima_verba(tipo, pagamentos, empresa)
    rotulo = folha_auxilio.ROTULO_DO_TIPO[tipo]
    # O fechamento da complementar fica no PAGAMENTO da 1ª geração do mês (o auxílio
    # é um por mês; a verba própria é que a separa).
    pagamento = (pagamentos[0]["tipo"] if pagamentos else "") or "fim_de_mes"
    base = {"ano": ano, "mes": mes, "tipo": pagamento, "auxilio": tipo, "empresa": empresa,
            "rotulo_auxilio": rotulo, "competencia": f"{mes:02d}/{ano}",
            "pagamentos": pagamentos, "ja_paga": bool(pagamentos), "verba": verba,
            "pessoas": [], "grupos": {}, "totais": {}, "a_pagar": [],
            "total_a_pagar": Decimal("0.00"), "empresas": [],
            "chave_da_selecao": _chave_da_selecao(tipo, ano, mes, empresa),
            "rotulo_a_descontar": f"{rotulo} {mes:02d}/{ano}",
            "chave_a_descontar": f"{tipo}-{ano}-{mes:02d}",
            "rotulo_do_relatorio": f"{rotulo} complementar {numero(verba)} · {mes:02d}/{ano}",
            "prefixo_do_relatorio": f"{rotulo} complementar"}
    calculado = folha_auxilio.calcular(tipo, ano, mes, empresa)
    base["empresas"] = calculado.get("empresas") or []
    if not base["ja_paga"]:
        return base
    pagos = pago_por_cpf(ano, mes, pagamentos)
    if empresa:
        # Só quem é da empresa escolhida: sem isso, quem é de outra apareceria como
        # "saiu da conta nova".
        alvo = "" if empresa == empresa_da_folha.SEM_CNPJ else empresa
        cnpjs = empresa_da_folha.cnpj_por_cpf()
        pagos = {c: v for c, v in pagos.items() if cnpjs.get(c, "") == alvo}
    novas, ajustes = _novas(calculado)
    linhas = fcomp.comparar(novas, pagos, ajustes)
    for l in linhas:
        if l["saiu"]:
            l["motivos"] = [f"sem {rotulo.lower()} a receber na conta de hoje"]
    return fcomp.finalizar(base, linhas, selecao(tipo, ano, mes, empresa))
