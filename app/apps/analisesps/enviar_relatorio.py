"""MANDAR O RELATÓRIO COMPLETO DIRETO PARA UM GRUPO OU CONTATO DO WHATSAPP (07/12/2026).

O dono: *"quando eu gero o relatório completo do grupo, eu quero poder encaminhar
esse relatório, ao invés de baixar (…) num grupo. Lá dentro da mensageria (…) a gente
cadastra lá o ID do grupo (…) Grupo ou contatos. (…) mesclar esse grupo de encaminhar
comprovante com os contatos que a gente tem também de encaminhar mensagem do WhatsApp
(…) permitindo gerar o relatório e já encaminhar direto no grupo, sem precisar baixar e
copiar para o WhatsApp."*

OS DESTINOS SÃO UMA LISTA SÓ, montada na hora a partir de duas bases que já existem:
  1. Mensageria › "Encaminhar comprovantes" (`mensageria.comprovante_destinos`): os
     GRUPOS do WhatsApp (com o ID) e as pessoas de canal WhatsApp;
  2. os contatos do "Encaminhar" do Análise de SPs (`encaminhar.listar_contatos`).
  Telefone repetido aparece uma vez. Nada é copiado de uma base para a outra: cadastra-se
  onde já se cadastrava.

O ENVIO sai pelo WhatsApp DA EMPRESA (Z-API) com as regras da Mensageria — o tipo
"Encaminhar SP" (`analisesps.encaminhar`, a chave geral do WhatsApp), o teto por hora e
por dia, a trava de desligados e o registro em ERP › Mensagens. O PDF vai INTEIRO na
mensagem (base64), sem link público. Pelas mesmas peças de baixo que a Mensageria usa
para grupo (`notificador._wa_enviar_arquivo` com o destino intacto — o `notificar`
limparia o "-group" do ID). Nenhuma linha da Mensageria foi alterada.

O destino vem SEMPRE desta lista, pelo identificador dela — nunca um telefone ou ID de
grupo digitado na tela.

CUSTO: abrir a lista = 2 leituras do banco; enviar = 1 mensagem por destino escolhido.
"""
from __future__ import annotations

import base64
import logging
import os
import re

logger = logging.getLogger("analisesps.enviar_relatorio")

TIPO = "analisesps.encaminhar"
ORIGEM = "relatório completo do lote"
MAXIMO_MB = 40          # base64 numa mensagem só: acima disso, gerar sem os anexos


def _digitos(v) -> str:
    return re.sub(r"\D", "", str(v or ""))


def _da_mensageria() -> list[dict]:
    """Os destinos de WhatsApp do "Encaminhar comprovantes". [] sem a Mensageria."""
    try:
        from app.apps.mensageria import comprovantes as mc, db as mdb
        if not mdb.disponivel():
            return []
        with mdb.conexao() as conn:
            if not mc.instalado(conn):
                return []
            linhas = mc.listar(conn)
    except Exception:  # noqa: BLE001 — sem a Mensageria, ficam os contatos daqui
        logger.warning("Relatório: não li os destinos da Mensageria", exc_info=True)
        return []
    saida = []
    for d in linhas:
        if not d.get("ativo") or d.get("canal") != "WHATSAPP" or d.get("sem_destino"):
            continue
        destino = str(d.get("destino") or "").strip()
        if not destino:
            continue
        grupo = d.get("tipo") == "GRUPO"
        saida.append({"id": f"m{d['id']}", "nome": d.get("nome") or destino,
                      "tipo": "Grupo" if grupo else "Pessoa", "destino": destino,
                      "grupo": grupo, "telefone": "" if grupo else destino})
    return saida


def destinos() -> list[dict]:
    """A lista única: grupos primeiro, depois pessoas, por nome; telefone repetido
    aparece uma vez (fica o da Mensageria)."""
    from . import encaminhar
    lista = _da_mensageria()
    telefones = {_digitos(d["telefone"])[-11:] for d in lista if d["telefone"]}
    for c in encaminhar.listar_contatos():
        tel = encaminhar.telefone_normalizado(c.get("telefone"))
        if not tel or tel[-11:] in telefones:
            continue
        telefones.add(tel[-11:])
        lista.append({"id": f"c{tel}", "nome": c.get("nome") or tel, "tipo": "Contato",
                      "destino": tel, "grupo": False, "telefone": tel})
    lista.sort(key=lambda d: (not d["grupo"], str(d["nome"]).lower()))
    return lista


def _enviar_um(d: dict, conteudo_b64: str, nome_arquivo: str, legenda: str,
               decisao, conn_factory) -> tuple[str, str]:
    from app.apps import notificador as n
    from app.apps.mensageria import core

    def registrar(status, detalhe):
        try:
            with conn_factory() as conn:
                core.registrar(conn, tipo=TIPO, canal="whatsapp", destinatario=d["destino"][:40],
                               cpf="", texto=legenda, nome_arquivo=nome_arquivo, status=status,
                               detalhe=str(detalhe or "")[:250], origem=ORIGEM)
        except Exception:  # noqa: BLE001
            logger.warning("Relatório: não registrei o envio", exc_info=True)

    if "whatsapp" not in (decisao.canais or ()):
        motivo = decisao.motivo or ("o tipo \"Encaminhar SP\" não deixa sair pelo WhatsApp "
                                    "(ERP › Mensagens)")
        registrar("DESLIGADO", motivo)
        return "DESLIGADO", motivo
    if not d["grupo"]:
        from app.apps.mensageria import telegram_cadastro as tc
        with conn_factory() as conn:
            bloqueio = tc.motivo_do_bloqueio(conn, telefone=d["telefone"])
        if bloqueio:
            registrar("BARRADO", bloqueio)
            return "BARRADO", bloqueio
    with conn_factory() as conn:
        cabe, motivo = core.cabe_no_teto(conn)
    if not cabe:
        registrar("LIMITE", motivo)
        return "LIMITE", motivo
    r = n._wa_enviar_arquivo(d["destino"], "documento", arquivo_base64=conteudo_b64,
                             nome_arquivo=nome_arquivo, legenda=legenda)
    status = "ENVIADO" if r.get("ok") else "FALHOU"
    detalhe = str(r.get("detalhe") or r.get("erro") or "")
    registrar(status, detalhe)
    return status, detalhe


def enviar(caminho: str, nome_arquivo: str, escolhidos, legenda: str = "",
           quem: str = "") -> dict:
    """Manda o PDF para os destinos `escolhidos` (identificadores de `destinos()`).
    `{"destinos": [{"nome", "tipo", "status", "detalhe"}]}`. ValueError com a frase
    para a tela quando não dá para começar."""
    from app.apps.mensageria import core, db as mdb
    pedidos = [str(e) for e in (escolhidos or []) if str(e).strip()]
    if not pedidos:
        raise ValueError("Escolha ao menos um grupo ou contato.")
    if not caminho or not os.path.exists(caminho):
        raise ValueError("O relatório não existe mais (o serviço pode ter sido renovado). "
                         "Gere de novo.")
    tamanho = os.path.getsize(caminho)
    if tamanho > MAXIMO_MB * 1024 * 1024:
        raise ValueError(f"O relatório tem {tamanho / 1048576:.0f} MB — grande demais para "
                         f"mandar numa mensagem (até {MAXIMO_MB} MB). Gere sem embutir os "
                         "documentos e mande de novo.")
    if not mdb.disponivel():
        raise ValueError("A central de mensagens (ERP › Mensagens) não está disponível agora.")
    por_id = {d["id"]: d for d in destinos()}
    alvos = [por_id[p] for p in dict.fromkeys(pedidos) if p in por_id]
    if not alvos:
        raise ValueError("Os destinos escolhidos não estão mais na lista — abra de novo.")
    with open(caminho, "rb") as arquivo:
        conteudo_b64 = base64.b64encode(arquivo.read()).decode("ascii")
    with mdb.conexao() as conn:
        decisao = core.decidir(conn, TIPO)
    legenda = " ".join(str(legenda or "").split())[:900]
    saida = []
    for d in alvos:
        status, detalhe = _enviar_um(d, conteudo_b64, nome_arquivo, legenda, decisao,
                                     mdb.conexao)
        saida.append({"nome": d["nome"], "tipo": d["tipo"], "status": status, "detalhe": detalhe})
    logger.info("Relatório completo: %s mandou %s para %d destino(s): %s", quem or "?",
                nome_arquivo, len(saida), ", ".join(f"{s['nome']}={s['status']}" for s in saida))
    return {"destinos": saida}
