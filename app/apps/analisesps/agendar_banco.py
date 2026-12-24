# -*- coding: utf-8 -*-
"""
AGENDAR BANCO — o pedido de agendamento para o Robô Bradesco v3 (20/12/2026).

O dono: *"eu tenho um robô python que faz a leitura da planilha e agenda no banco
(…) ele utiliza o Agendar como parâmetro. Eu criei uma nova versão do robô. Vou
manter as duas versões. Só que a V3 o robô recebe as informações e já executa de
imediato o agendamento (…) quero criar um novo botão chamado Agendar Banco."*

COMO FUNCIONA, e a ORDEM importa:

1. **As travas**, SP por SP — as do "Agendar" de sempre (validação, chave Pix
   "Atualizar Chave", sem obra) MAIS as do filtro da aba SPsAgendar, de onde o
   robô antigo lê: Status Pgt = Pagar, Validação = Sim, forma de pagamento que o
   robô paga (Pix, BeeVale com "Beevale" na informação de pagamento, Boleto com
   código válido). A presa volta com o motivo; as outras seguem.
2. **A coluna AB vira "Agendando"** — na planilha, NA HORA (não pela fila), e no
   banco daqui. É o que impede o robô ANTIGO de pegar a mesma SP: o filtro dele
   só lê "Agendar"/"falhaagendar". Se a planilha não aceitar, NADA é enviado.
3. **O pedido vai para a pasta `fila/` do robô no Dropbox**, com tudo o que ele
   precisa (o robô v3 não lê planilha) e com `"origem": "planilha"` — é o robô
   que grava o resultado na coluna AB (Agendado / verificar / falhaagendar), e a
   sincronização traz para cá. O `solicitante` é quem apertou o botão.
   Se o Dropbox recusar, a coluna AB volta ao que era.

⚠️ POR QUE "AGENDANDO" NÃO PASSA PELA FILA DE ESCRITA: a fila é assíncrona. Se o
robô respondesse antes de ela drenar, o "Agendando" atrasado APAGARIA o resultado
dele ("Agendado") — e a SP voltaria a parecer não agendada, convidando a pagar de
novo. Pelo mesmo motivo, o que estiver pendente na fila para a coluna AB destas
SPs sai dela.

Custo por clique: 2 idas ao Google (a coluna A, para achar a linha de cada SP — a
mesma leitura da fila de escrita —, e a gravação da AB) e 1 ao Dropbox.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import os
import re
import unicodedata
from decimal import Decimal, InvalidOperation

logger = logging.getLogger("analisesps.agendar_banco")

# A pasta de entrada do robô v3, na conta do Dropbox que o sistema já usa (a da
# baixa de comprovantes). Ajustável sem mexer no código.
PASTA_DA_FILA = os.getenv("ANALISESPS_ROBO_BRADESCO_FILA",
                          "/MARCELO/MARCELO/Python/BWS/Bradesco_Pgt_VM/fila")

AGENDANDO = "Agendando"
ACAO = "Agendar Banco"
CENTRO_DO_CONSORCIO = "IFPESANTACRUZ"
# Conta que NÃO é paga pelo robô do Bradesco (20/12/2026, o dono: *"uma outra
# trava para que não dispara o botão: se a conta for 92945-9"*). Vale pelo
# número, com qualquer dígito: a mesma conta aparece como 92945-8 no OMIE.
CONTAS_FORA_DO_ROBO = ("92945",)
MAXIMO_POR_PEDIDO = 100


class ErroDoAgendamento(RuntimeError):
    """Não deu para mandar. A frase vai inteira para a tela."""


def _normal(texto) -> str:
    cru = unicodedata.normalize("NFKD", " ".join(str(texto or "").split()))
    return "".join(c for c in cru if not unicodedata.combining(c)).lower()


# ---------------------------------------------------------------------------
# A CHAVE PIX: o tipo e a chave, como o robô pede
# ---------------------------------------------------------------------------
_UUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")


def tipo_da_chave(info_pgt: str) -> tuple:
    """`(pix_tipo, chave)` a partir da coluna Y, ou `(None, motivo)`.

    As MESMAS regras que montam o QR do Pix nesta tela (`pix_brcode.normalizar_chave`),
    só que devolvendo também o TIPO, que o robô exige. ⚠️ NÃO CHUTA: texto que não
    for claramente uma chave (sobrou palavra em volta, número de tamanho estranho)
    volta como motivo — mandar ao banco uma chave adivinhada é pagar a quem não é."""
    from .pix_brcode import _cpf_valido, eh_copia_cola, limpar_rotulo
    bruta = limpar_rotulo(info_pgt or "")
    if not bruta:
        return None, "sem chave Pix na informação de pagamento"
    if eh_copia_cola(bruta):
        return "copiaecola", re.sub(r"[\r\n\t]+", "", bruta).strip()
    if "@" in bruta and not re.search(r"\s", bruta):
        return "email", bruta.strip(" ,;.")
    if _UUID.fullmatch(bruta):
        return "aleatoria", bruta.lower()
    if re.search(r"[A-Za-z]", bruta):
        return None, f"chave Pix não reconhecida: \"{bruta[:40]}\""
    dig = re.sub(r"\D", "", bruta)
    if bruta.startswith("+") or re.search(r"\(\s*\d{2}\s*\)", bruta):
        if len(dig) in (10, 11):
            return "telefone", dig
        if len(dig) in (12, 13) and dig.startswith("55"):
            return "telefone", dig[2:]
    if re.fullmatch(r"\d{3}\.\d{3}\.\d{3}-\d{2}", bruta):
        return "cpf", dig
    if re.fullmatch(r"\d{2}\.\d{3}\.\d{3}/\d{4}-\d{2}", bruta):
        return "cnpj", dig
    if len(dig) in (12, 13) and dig.startswith("55"):
        return "telefone", dig[2:]
    if len(dig) == 11:
        return ("cpf", dig) if _cpf_valido(dig) else ("telefone", dig)
    if len(dig) == 10:
        return "telefone", dig
    if len(dig) == 14:
        return "cnpj", dig
    return None, f"chave Pix não reconhecida: \"{bruta[:40]}\""


# ---------------------------------------------------------------------------
# AS TRAVAS e o PAGAMENTO de uma SP
# ---------------------------------------------------------------------------
def _valor(sp: dict) -> Decimal | None:
    bruto = sp.get("valor_num")
    if bruto in (None, ""):
        from .formatos import para_numero
        bruto = para_numero(sp.get("valor"))
    try:
        v = Decimal(str(bruto)).quantize(Decimal("0.01"))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return v if v > 0 else None


def pagamento(sp: dict, linha: int | None = None) -> tuple:
    """`(pagamento_para_o_robo, [])` ou `(None, [motivos])`. PURA.

    `sp`: a SP como está no banco daqui (as chaves de `colunas`, mais `valor_num`)."""
    from .pagamentos import (atualizar_sp, boleto_invalido, chave_a_atualizar,
                             pix_para_chave_bloqueada)
    motivos = []
    status = _normal(sp.get("status_pgt"))
    agend = _normal(sp.get("agendado"))
    forma = _normal(sp.get("forma_pagamento"))
    info = str(sp.get("info_pgt") or "")

    # As do "Agendar" de sempre.
    if not _normal(sp.get("validacao")).startswith("sim"):
        motivos.append("sem validação (Validação precisa estar \"Sim\")")
    if atualizar_sp(sp.get("centro_custo"), sp.get("status_pgt")):
        motivos.append("sem obra (Atualizar SP)")
    if chave_a_atualizar(sp.get("forma_pagamento"), info, sp.get("status_pgt")):
        bloqueada = pix_para_chave_bloqueada(info, sp.get("status_pgt"))
        motivos.append(f"Pix para {bloqueada} — não se paga mais assim (Atualizar Pix)"
                       if bloqueada else "sem chave Pix (Atualizar Pix)")
    # As do filtro da aba SPsAgendar (o que o robô antigo lê).
    if status != "pagar":
        motivos.append(f"Status Pgt é \"{sp.get('status_pgt') or 'vazio'}\", não \"Pagar\"")
    if agend in ("agendado", "agendando", "verificar"):
        motivos.append(f"já está \"{sp.get('agendado')}\"")
    elif agend == "agendar":
        motivos.append("está na fila do robô antigo (\"Agendar\") — desagende antes, "
                       "para não sair em dobro")
    valor = _valor(sp)

    item = {"id": str(sp.get("id") or "").strip(),
            "credor": str(sp.get("credor") or "").strip(),
            "documento": str(sp.get("documento") or "").strip()}
    if linha:
        item["linha_planilha"] = int(linha)
    conta = str(sp.get("conta") or "").strip()
    numero_da_conta = re.sub(r"\D", "", conta.split("-")[0]).lstrip("0")
    if numero_da_conta in CONTAS_FORA_DO_ROBO:
        motivos.append(f"a conta {conta} não é paga pelo robô do banco")
    if re.search(r"\d+\s*-\s*\w", conta):
        item["conta_debito"] = conta
    # O que a coluna AB tinha ANTES do "Agendando": o robô devolve esse valor se o
    # pedido não chegar a começar (o dono, 20/12/2026: *"bastaria avisar. Não
    # haverá mudança de status"*).
    item["ab_anterior"] = str(sp.get("agendado") or "")
    if _normal(sp.get("centro_custo")) == _normal(CENTRO_DO_CONSORCIO):
        item["empresa"] = "consorcio"

    if forma in ("pix", "beevale"):
        if forma == "beevale" and "Beevale" not in info:
            motivos.append("BeeVale sem \"Beevale\" na informação de pagamento")
        pix_tipo, chave = tipo_da_chave(info)
        if not pix_tipo:
            if not chave_a_atualizar(sp.get("forma_pagamento"), info, sp.get("status_pgt")):
                motivos.append(chave)
        else:
            item.update({"tipo": "pix", "pix_tipo": pix_tipo, "chave": chave})
            if valor is not None:
                item["valor"] = float(valor)
            elif pix_tipo != "copiaecola":
                motivos.append("sem valor")
    elif forma == "boleto":
        codigo = re.sub(r"\D", "", str(sp.get("codigo_barras") or ""))
        # A mesma conferência da etiqueta "Boleto inválido" (22/12/2026): dígitos
        # e dígito verificador, não só o tamanho.
        motivo = boleto_invalido("Boleto", sp.get("codigo_barras"), sp.get("status_pgt"))
        if motivo or "INVALIDO" in str(sp.get("codigo_barras") or "").upper() \
                or len(codigo) not in (44, 47, 48):
            motivos.append(f"boleto inválido ({motivo or 'sem código de barras válido'})")
        else:
            item.update({"tipo": "convenio" if codigo.startswith("8") else "boleto",
                         "codigo_barras": codigo})
            if valor is not None:
                item["valor"] = float(valor)
    elif forma in ("transferencia bancaria",):
        motivos.append("transferência bancária ainda não vai pelo Agendar Banco "
                       "(use o Agendar, do robô antigo)")
    else:
        motivos.append(f"forma de pagamento \"{sp.get('forma_pagamento') or 'vazia'}\" "
                       "não é paga pelo robô")

    return (None, motivos) if motivos else (item, [])


def pedido(pagamentos: list, quem: str) -> dict:
    """O arquivo que vai para a fila do robô. PURA."""
    return {"tipo": "agendar", "origem": "planilha",
            "solicitante": f"{quem or 'sem nome'} (Análise de SPs)",
            "pagamentos": pagamentos}


def nome_do_pedido(quem: str, agora: dt.datetime) -> str:
    """`agendar_20261220_153012_marcelo` — único e legível no WhatsApp do robô."""
    pessoa = re.sub(r"[^a-z0-9]+", "", _normal(quem).split(" ")[0] if quem else "")[:20]
    return f"agendar_{agora:%Y%m%d_%H%M%S}" + (f"_{pessoa}" if pessoa else "")


# ---------------------------------------------------------------------------
# MANDAR: banco daqui, planilha e Dropbox, nesta ordem
# ---------------------------------------------------------------------------
def _ler_sps(ids: list) -> dict:
    from . import colunas
    from .db import consultar
    campos = ["id", "credor", "documento", "valor", "centro_custo", "forma_pagamento",
              "status_pgt", "info_pgt", "agendado", "validacao", "codigo_barras",
              "conta"]
    assert all(c in colunas.CHAVES for c in campos)
    marcas = ",".join("?" * len(ids))
    linhas = consultar(
        f"SELECT {', '.join(campos)}, valor_num FROM analisesps.sps "
        f" WHERE id IN ({marcas})", tuple(ids))
    return {str(l[0]): dict(zip(campos + ["valor_num"], l)) for l in linhas}


def _linhas_na_planilha(aba, ids: list) -> dict:
    """{id: número da linha na SPsBD} — a mesma leitura da coluna A da fila."""
    from . import colunas
    from .credenciais import com_retry
    coluna = com_retry(lambda: aba.col_values(colunas.COLS["id"].idx + 1))
    quero = set(ids)
    achadas = {}
    for numero in range(colunas.PRIMEIRA_LINHA_DADOS, len(coluna) + 1):
        sp_id = str(coluna[numero - 1] or "").strip()
        if sp_id in quero and sp_id not in achadas:
            achadas[sp_id] = numero
    return achadas


def _conferir_agendando(aba, sps: dict, ids: list) -> None:
    """"Agendando" aqui pode ser velho: confere na PLANILHA e corrige o banco daqui.

    20/12/2026 (SP 1493373894): o robô parou antes de enviar e devolveu o status
    anterior NA PLANILHA — é lá que ele escreve. Mas a sincronização só traz a linha
    cujo carimbo mudou, e a escrita do robô não muda o carimbo: o banco daqui ficou
    "Agendando" e o reenvio pelo WhatsApp foi recusado ("já está Agendando").
    Só custa uma leitura ao Google quando há SP em "Agendando"; se a planilha também
    disser "Agendando" (o robô ainda está nela), a trava continua."""
    from . import colunas
    from .sincronizacao import _ler_colunas
    try:
        lidas = _ler_colunas(aba, ["id", "agendado"])
    except Exception:  # noqa: BLE001 — sem a planilha, vale o que o banco diz
        logger.warning("Agendar Banco: não consegui conferir o \"Agendando\" na planilha.",
                       exc_info=True)
        return
    col_id, col_ab = lidas["id"], lidas["agendado"]
    quero, vistas, corrigidas = set(ids), set(), {}
    for numero in range(colunas.PRIMEIRA_LINHA_DADOS, len(col_id) + 1):
        sp_id = str(col_id[numero - 1] or "").strip()
        if sp_id not in quero or sp_id in vistas:
            continue
        vistas.add(sp_id)
        valor = str(col_ab[numero - 1] or "").strip() if numero - 1 < len(col_ab) else ""
        if _normal(valor) != "agendando":
            corrigidas[sp_id] = valor
    if not corrigidas:
        return
    from .db import conexao
    with conexao() as conn:
        for sp_id, valor in corrigidas.items():
            conn.execute("UPDATE analisesps.sps SET agendado = ?, atualizado_em = now() "
                         " WHERE id = ?", (valor, sp_id))
        conn.commit()
    for sp_id, valor in corrigidas.items():
        sps[sp_id]["agendado"] = valor
    logger.info("Agendar Banco: \"Agendando\" velho corrigido pela planilha: %s", corrigidas)


def _escrever_ab(aba, linhas: dict, valores: dict) -> None:
    from . import colunas
    from .credenciais import com_retry
    letra = colunas.COLS["agendado"].letra
    atualizacoes = [{"range": f"{letra}{linhas[i]}", "values": [[valores[i]]]}
                    for i in valores]
    if atualizacoes:
        com_retry(lambda: aba.batch_update(atualizacoes, value_input_option="USER_ENTERED"))


def _subir_no_dropbox(conteudo: bytes, caminho: str) -> None:
    import dropbox
    from app.apps.baixabradesco.storage import get_dropbox_client
    get_dropbox_client().files_upload(conteudo, caminho, mode=dropbox.files.WriteMode.add,
                                      autorename=False)


def _gravar_aqui(ids_e_valores: dict, anteriores: dict, quem: str, perfil: str) -> None:
    """A coluna AB no banco daqui, com o log — e SEM a fila de escrita (ver o topo)."""
    from .db import conexao, tem_coluna
    com_pessoa = tem_coluna("log_alteracoes", "pessoa")
    with conexao() as conn:
        for sp_id, valor in ids_e_valores.items():
            conn.execute("UPDATE analisesps.sps SET agendado = ?, atualizado_em = now() "
                         " WHERE id = ?", (valor, sp_id))
            conn.execute("DELETE FROM analisesps.fila WHERE sp_id = ? AND coluna = 'agendado'",
                         (sp_id,))
            if com_pessoa:
                conn.execute(
                    "INSERT INTO analisesps.log_alteracoes (sp_id, coluna, valor, "
                    "  valor_anterior, acao, perfil, pessoa, status, enviado_em) "
                    "VALUES (?, 'agendado', ?, ?, ?, ?, ?, 'enviado', now())",
                    (sp_id, valor, anteriores.get(sp_id), ACAO, perfil, quem))
            else:
                conn.execute(
                    "INSERT INTO analisesps.log_alteracoes (sp_id, coluna, valor, "
                    "  valor_anterior, acao, perfil, status, enviado_em) "
                    "VALUES (?, 'agendado', ?, ?, ?, ?, 'enviado', now())",
                    (sp_id, valor, anteriores.get(sp_id), ACAO, perfil))
        conn.commit()


def agendar(ids: list, quem: str, perfil: str = "", agora: dt.datetime | None = None,
            aba=None, subir=None) -> dict:
    """Manda as SPs ao robô v3. `{"ok", "enviadas": [...], "presas": [{id, motivos}],
    "pedido": nome}`. `aba`/`subir` para os testes (a planilha e o Dropbox)."""
    from .horario import agora as agora_br
    ids = [str(i).strip() for i in ids if str(i).strip()]
    if not ids:
        raise ErroDoAgendamento("Nenhuma SP selecionada.")
    if len(ids) > MAXIMO_POR_PEDIDO:
        raise ErroDoAgendamento(f"São no máximo {MAXIMO_POR_PEDIDO} SPs por pedido ao robô.")
    sps = _ler_sps(ids)
    no_agendando = [i for i in ids if i in sps and _normal(sps[i].get("agendado")) == "agendando"]
    if no_agendando:
        if aba is None:
            from .sincronizacao import _aba_sps
            aba = _aba_sps()
        _conferir_agendando(aba, sps, no_agendando)
    presas = [{"id": i, "motivos": ["não existe na base"]} for i in ids if i not in sps]
    prontos = {}
    for i in ids:
        if i not in sps:
            continue
        item, motivos = pagamento(sps[i])
        if motivos:
            presas.append({"id": i, "motivos": motivos})
        else:
            prontos[i] = item
    if not prontos:
        return {"ok": False, "enviadas": [], "presas": presas, "pedido": None}

    if aba is None:
        from .sincronizacao import _aba_sps
        aba = _aba_sps()
    try:
        linhas = _linhas_na_planilha(aba, list(prontos))
    except Exception as e:  # noqa: BLE001 — sem a planilha, nada sai
        raise ErroDoAgendamento(f"Não consegui ler a planilha SPsBD ({e}). Nada foi enviado.") from e
    for i in [i for i in prontos if i not in linhas]:
        presas.append({"id": i, "motivos": ["não achei a linha dela na SPsBD"]})
        prontos.pop(i)
    if not prontos:
        return {"ok": False, "enviadas": [], "presas": presas, "pedido": None}

    anteriores = {i: str(sps[i].get("agendado") or "") for i in prontos}
    # 1. A PLANILHA PRIMEIRO: "Agendando" tira a SP do filtro do robô antigo.
    try:
        _escrever_ab(aba, linhas, {i: AGENDANDO for i in prontos})
    except Exception as e:  # noqa: BLE001
        raise ErroDoAgendamento(f"A planilha não aceitou o \"Agendando\" ({e}). Nada foi enviado.") from e
    _gravar_aqui({i: AGENDANDO for i in prontos}, anteriores, quem, perfil)

    # 2. O PEDIDO AO ROBÔ.
    agora = agora or agora_br()
    nome = nome_do_pedido(quem, agora)
    pagamentos = [dict(prontos[i], linha_planilha=linhas[i]) for i in prontos]
    conteudo = json.dumps(pedido(pagamentos, quem), ensure_ascii=False, indent=1).encode("utf-8")
    try:
        (subir or _subir_no_dropbox)(conteudo, f"{PASTA_DA_FILA.rstrip('/')}/{nome}.json")
    except Exception as e:  # noqa: BLE001 — volta a coluna AB ao que era
        logger.exception("Agendar Banco: o Dropbox recusou o pedido %s", nome)
        try:
            _escrever_ab(aba, linhas, anteriores)
        finally:
            _gravar_aqui(anteriores, {i: AGENDANDO for i in prontos}, quem, perfil)
        raise ErroDoAgendamento(
            f"O Dropbox não aceitou o pedido ao robô ({e}). Nada foi agendado, e a "
            "coluna Agendado voltou ao que era.") from e
    logger.info("Agendar Banco: %s mandou %d SP(s) ao robô (pedido %s).",
                quem or "sem nome", len(prontos), nome)
    return {"ok": True, "enviadas": list(prontos), "presas": presas, "pedido": nome}


# ---------------------------------------------------------------------------
# DESAGENDAR PELO GRUPO DO WHATSAPP (20/12/2026)
#
# O dono: *"poderia ter o comando desagendar pelo WhatsApp"*. Só o que NÃO foi ao
# banco: "Agendado" e "verificar" continuam na tela do Análise de SPs, porque ali o
# desagendar libera o robô para mandar de novo — e isso só pode depois de excluir
# no banco (senão sai em dobro). Pelo grupo, qualquer um do grupo manda.
# ---------------------------------------------------------------------------
def desagendar(ids: list, quem: str, aba=None, forcar: bool = False, subir=None) -> dict:
    """`{"desagendadas": [...], "presas": [{id, motivos}], "conferir": [...]}`. Grava
    "Desagendar" pelo mesmo caminho da tela (banco daqui, fila da planilha e log) e, como
    a tela, avisa o robô ("liberar") das que passaram por ele.

    "Agendado"/"verificar" PODEM ter ido ao banco: sem `forcar`, ficam presas e voltam em
    `conferir`. `forcar` é o "liberar" do WhatsApp (20/12/2026, o dono: "nessa situação
    era pra conseguir reverter") — quem manda já conferiu no banco que não está lá, ou
    excluiu. É o mesmo que o desagendar da tela já permite."""
    ids = [str(i).strip() for i in ids if str(i).strip()]
    if not ids:
        raise ErroDoAgendamento("Nenhuma SP informada.")
    if len(ids) > MAXIMO_POR_PEDIDO:
        raise ErroDoAgendamento(f"São no máximo {MAXIMO_POR_PEDIDO} SPs por vez.")
    sps = _ler_sps(ids)
    no_agendando = [i for i in ids if i in sps and _normal(sps[i].get("agendado")) == "agendando"]
    if no_agendando:
        if aba is None:
            from .sincronizacao import _aba_sps
            aba = _aba_sps()
        _conferir_agendando(aba, sps, no_agendando)
    presas, prontas, conferir = [], [], []
    for i in ids:
        if i not in sps:
            presas.append({"id": i, "motivos": ["não existe na base"]})
            continue
        agend = _normal(sps[i].get("agendado"))
        if agend in ("agendado", "verificar") and forcar:
            prontas.append(i)
        elif agend in ("agendado", "verificar"):
            conferir.append(i)
            presas.append({"id": i, "motivos": [
                "foi agendada" if agend == "agendado"
                else "está \"verificar\" (o robô não confirmou o agendamento)"]})
        elif agend == "agendando":
            presas.append({"id": i, "motivos": ["o robô ainda está com ela — espere o resultado"]})
        elif agend in ("", "desagendar"):
            presas.append({"id": i, "motivos": ["não está agendada"]})
        else:
            prontas.append(i)
    if prontas:
        from .web import _gravar_alteracao
        resposta = _gravar_alteracao(prontas, "agendado", "Desagendar", "Desagendar",
                                     perfil="WhatsApp", quem=quem)
        if not (isinstance(resposta, dict) and resposta.get("ok")):
            erro = resposta[0].get("erro") if isinstance(resposta, tuple) else str(resposta)
            raise ErroDoAgendamento(f"Não consegui desagendar ({erro}).")
        logger.info("Desagendar pelo WhatsApp: %s desagendou %s%s", quem, prontas,
                    " (liberar)" if forcar else "")
    robo = {"liberadas": [], "erro": ""}
    if prontas:
        # Como a tela: sem o "liberar", o robô recusaria a SP para sempre como "já
        # processada". Não bloqueia — o desagendar já valeu.
        try:
            robo = liberar(prontas, quem, subir=subir)
        except Exception as e:  # noqa: BLE001
            logger.exception("Desagendar pelo WhatsApp: não consegui avisar o robô")
            robo = {"liberadas": [], "erro": f"o aviso ao robô não foi ({e})"}
    return {"desagendadas": prontas, "presas": presas, "conferir": conferir, "robo": robo}


# ---------------------------------------------------------------------------
# DESAGENDAR → "liberar" (o fluxograma do robô, seção "Sistema")
#
# O robô v3 guarda tudo o que já mandou ao banco e devolve "ignorado" se a mesma SP
# vier de novo — é a última trava contra pagar em dobro. Quando a SP é desagendada
# AQUI (e o pagamento EXCLUÍDO À MÃO no banco), o robô precisa saber, senão ela
# nunca mais agenda por ele. Só vai para as SPs que passaram pelo Agendar Banco.
# ---------------------------------------------------------------------------
def passaram_pelo_robo(ids: list) -> list:
    from .db import consultar
    ids = [str(i) for i in ids if str(i).strip()]
    if not ids:
        return []
    marcas = ",".join("?" * len(ids))
    return [str(l[0]) for l in consultar(
        "SELECT DISTINCT sp_id FROM analisesps.log_alteracoes "
        f" WHERE acao = ? AND sp_id IN ({marcas})", (ACAO,) + tuple(ids))]


def liberar(ids: list, quem: str, agora: dt.datetime | None = None, subir=None) -> dict:
    """Manda o "liberar" das SPs que passaram pelo robô. Nunca levanta."""
    from .horario import agora as agora_br
    alvo = passaram_pelo_robo(ids)
    if not alvo:
        return {"liberadas": [], "erro": ""}
    agora = agora or agora_br()
    nome = nome_do_pedido(quem, agora).replace("agendar_", "liberar_", 1)
    corpo = {"tipo": "liberar", "solicitante": f"{quem or 'sem nome'} (Análise de SPs)",
             "ids": alvo}
    try:
        (subir or _subir_no_dropbox)(json.dumps(corpo, ensure_ascii=False).encode("utf-8"),
                                     f"{PASTA_DA_FILA.rstrip('/')}/{nome}.json")
    except Exception as e:  # noqa: BLE001
        logger.exception("Agendar Banco: o Dropbox recusou o liberar %s", nome)
        return {"liberadas": [], "erro": f"o aviso ao robô não foi ({e})"}
    return {"liberadas": alvo, "erro": ""}
