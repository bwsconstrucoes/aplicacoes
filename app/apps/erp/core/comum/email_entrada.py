# -*- coding: utf-8 -*-
"""
LER A CAIXA DE ENTRADA — o ERP recebendo e-mail, não só mandando.

O dono, em 05/11/2026, sobre o ponto cego que eu havia registrado:

> *"Isso é fundamental. Que agente é esse que depende de uma intervenção
> humana? Aí não é agente. Todo e-mail que chegar, vou ter que jogar os anexos?
> Não tem sentido nenhum. Então o ERP precisa estar fazendo a leitura das
> caixas de entrada, baixando anexo de forma completamente autônoma para saber
> o que fazer."*

Ele está certo. Este arquivo é o conserto.

**NENHUMA BIBLIOTECA NOVA ENTRA POR CAUSA DISTO:** `imaplib` e `email` são da
biblioteca padrão do Python. Era o único custo real que eu tinha a apontar, e
ele não existe.

**A CREDENCIAL NÃO É ENVVAR**, e isso é regra do repositório: a senha da caixa
fica **cifrada no banco** (`core/comum/segredos.py`, a mesma mecânica da senha
de SMTP das empresas) e é configurada na tela. Assim ligar a leitura não pede
deploy, e a senha não aparece em log, em tela nem no histórico do Git.

**COMO A RESPOSTA É CASADA COM O PEDIDO**, em três tentativas, da mais confiável
para a menos:

  1. **`In-Reply-To` / `References`** contra o `Message-ID` que o ERP gerou ao
     enviar. É o casamento certo: não depende de ninguém manter nada intacto.
  2. **A marca `[CT-00001]` no assunto**, para quando o cliente de e-mail do
     outro lado não devolve o cabeçalho (acontece).
  3. **O CPF no assunto ou no corpo**, quando há UM pedido aberto para aquela
     pessoa. Com mais de um, não escolhe: deixa SEM_DONO, porque anexar a
     rescisão no pedido de férias é pior que não anexar.

**O QUE ELE NUNCA FAZ:** apagar mensagem, responder sozinho, e arquivar anexo em
pedido que ele não casou com certeza. Mensagem sem dono vira linha na tela, com
o motivo escrito — "não achei de quem é" é informação; silêncio não é.
"""
from __future__ import annotations

import email
import imaplib
import logging
import re
from email.header import decode_header, make_header
from email.message import Message
from email.utils import parsedate_to_datetime
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.apps.erp.core.comum.auditoria import ErroValidacao
from app.apps.erp.core.comum.segredos import cifrar, decifrar
from app.apps.erp.db.models.cadastros import Parametro, Usuario

logger = logging.getLogger(__name__)

# As chaves na tabela `parametros`, que é onde o ERP guarda configuração de tela.
CHAVES = {
    "servidor": "email_entrada_servidor",
    "porta": "email_entrada_porta",
    "usuario": "email_entrada_usuario",
    "senha": "email_entrada_senha",          # cifrada
    "pasta": "email_entrada_pasta",
    "ligado": "email_entrada_ligado",
    "recuperacao": "email_entrada_recuperacao_90d_feita",
}
# Tamanho máximo de anexo que entra. Acima disso, a mensagem fica registrada com
# o motivo e ninguém fica sem saber: anexo de 80 MB numa instância que divide
# 2 GB com treze módulos derruba o monorepo inteiro, não só a leitura.
TETO_ANEXO = 25 * 1024 * 1024
# Quantas mensagens por rodada. Caixa com mil mensagens não lidas (a primeira
# vez que isso ligar) não pode virar uma rodada de uma hora.
TETO_MENSAGENS = 40
# Só as mensagens dos últimos N dias são olhadas (26/11/2026): a caixa do DP
# guarda anos de e-mail, e o que não é do agente fica não lido de propósito.
DIAS_OLHADOS = 30
# A recuperação única de 31/12/2026 (ver `rodada`): janela maior até a marca existir.
DIAS_DA_RECUPERACAO = 90
TETO_DA_RECUPERACAO = 120
CHAVE_RECUPERACAO = "recuperacao"          # chave em CHAVES
# A pasta para onde vai, lida, a mensagem que o agente casou com um pedido.
PASTA_DO_AGENTE = "Agente"
MARCA_PEDIDO = re.compile(r"\[(CT-\d{4,6})\]")
# ⚑ 26/11/2026 — número único: o e-mail novo leva o número da solicitação.
MARCA_SOLICITACAO = re.compile(r"\[(SDP-\d{4,6}(?:/\d{1,2})?)\]")
MARCA_DEVOLUCAO = re.compile(r"\[(DV-\d{4,6})\]")
SO_DIGITOS = re.compile(r"\D")
CPF_NO_TEXTO = re.compile(r"\b(\d{3}\.?\d{3}\.?\d{3}-?\d{2})\b")

TIPOS_QUE_ENTRAM = (
    "application/pdf", "image/jpeg", "image/png", "image/heic",
    "application/msword",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
)


# ---------------------------------------------------------------------------
# Configuração
# ---------------------------------------------------------------------------
def _ler(s: Session, chave: str, padrao: str = "") -> str:
    linha = s.get(Parametro, CHAVES[chave])
    return (linha.valor if linha is not None else padrao) or padrao


def _gravar(s: Session, chave: str, valor: str,
            usuario: Optional[Usuario] = None) -> None:
    nome = CHAVES[chave]
    linha = s.get(Parametro, nome)
    if linha is None:
        linha = Parametro(chave=nome, valor=valor)
        s.add(linha)
    else:
        linha.valor = valor
    if hasattr(linha, "alterado_por"):
        linha.alterado_por = usuario.id if usuario else None


def listar_mensagens(s: Session, *, busca: str = "", situacao: str = "",
                     de: Optional[str] = None, ate: Optional[str] = None,
                     limite: int = 300) -> list[dict[str, Any]]:
    """⚑ A CAIXA PESQUISÁVEL E LIGADA À SOLICITAÇÃO (01/12/2026). Ele: *"a
    partir dela, se tiver alguma associação, alguma solicitação, a gente poder
    clicar e abrir a solicitação daqui também (…) O e-mail aqui deveria ser
    pesquisável também (…) pelo número da SDP, remetente e tal."*

    `busca` procura no assunto, no remetente, no motivo, no texto guardado e
    nos números (SDP, CT, devolução); `situacao` é CASADA, SEM_DONO etc.
    Uma consulta só."""
    onde, p = ["TRUE"], {"lim": max(1, min(int(limite), 1000))}
    corpo = "coalesce(m.corpo, '')" if _tem_coluna_corpo(s) else "''"
    if busca.strip():
        onde.append(f"""(m.assunto ILIKE :b OR m.de ILIKE :b OR coalesce(m.motivo, '') ILIKE :b
                         OR {corpo} ILIKE :b OR coalesce(sol.numero, '') ILIKE :b
                         OR coalesce(p.numero, '') ILIKE :b OR coalesce(dv.numero, '') ILIKE :b
                         OR coalesce(c.nome, '') ILIKE :b)""")
        p["b"] = f"%{busca.strip()}%"
    if situacao:
        onde.append("m.situacao = :sit")
        p["sit"] = situacao.upper()
    if de:
        onde.append("(m.processado_em AT TIME ZONE 'America/Fortaleza')::date >= CAST(:de AS date)")
        p["de"] = de
    if ate:
        onde.append("(m.processado_em AT TIME ZONE 'America/Fortaleza')::date <= CAST(:ate AS date)")
        p["ate"] = ate
    linhas = s.execute(text(f"""
        SELECT m.id, m.message_id, m.de, m.assunto, m.situacao, m.motivo, m.anexos,
               m.arquivados, m.processado_em, m.recebido_em, m.pedido_id, m.devolucao_id,
               p.numero AS pedido_numero, sol.id AS solicitacao_id, sol.numero AS solicitacao_numero,
               dv.numero AS devolucao_numero, c.nome AS pessoa
          FROM email_entrada_mensagens m
          LEFT JOIN dp_pedidos p ON p.id = m.pedido_id
          LEFT JOIN dp_devolucoes dv ON dv.id = m.devolucao_id
          LEFT JOIN dp_solicitacoes sol ON sol.id = p.solicitacao_id
          LEFT JOIN colaboradores c ON c.id = coalesce(p.colaborador_id, dv.colaborador_id)
         WHERE {" AND ".join(onde)}
         ORDER BY m.processado_em DESC, m.id DESC LIMIT :lim"""), p).mappings().all()
    return [{**{k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in dict(l).items()}}
            for l in linhas]


def configuracao(s: Session) -> dict[str, Any]:
    """O que está configurado. A SENHA NUNCA SAI — só se ela existe."""
    senha = _ler(s, "senha")
    return {
        "servidor": _ler(s, "servidor"),
        "porta": int(_ler(s, "porta", "993") or 993),
        "usuario": _ler(s, "usuario"),
        "pasta": _ler(s, "pasta", "INBOX") or "INBOX",
        "tem_senha": bool(senha),
        "ligado": _ler(s, "ligado") == "1",
        # "usável" é diferente de "ligado": sem servidor e sem senha, ligar não
        # adianta — e a tela precisa dizer isso em vez de deixar apertar um
        # botão que não faz nada.
        "usavel": bool(_ler(s, "servidor") and _ler(s, "usuario") and senha),
    }


def configurar(s: Session, dados: dict[str, Any],
               usuario: Optional[Usuario] = None) -> dict[str, Any]:
    for campo in ("servidor", "usuario", "pasta"):
        if campo in dados:
            _gravar(s, campo, str(dados[campo] or "").strip(), usuario)
    if "porta" in dados:
        _gravar(s, "porta", str(int(dados["porta"] or 993)), usuario)
    aviso = ""
    if dados.get("senha"):
        # CIFRADA, NUNCA EM CLARO. Mesma mecânica da senha de SMTP. E a falta da
        # chave do cofre NÃO derruba o resto: o servidor e o usuário são salvos,
        # e o recado diz o que falta — o contrário faria a pessoa perder o que
        # digitou por causa de uma variável de ambiente.
        try:
            _gravar(s, "senha", cifrar(str(dados["senha"])), usuario)
        except ErroValidacao as e:
            aviso = str(e)
    if "ligado" in dados:
        _gravar(s, "ligado", "1" if dados["ligado"] else "0", usuario)
    s.flush()
    return {**configuracao(s), "aviso": aviso}


# ---------------------------------------------------------------------------
# A conexão
# ---------------------------------------------------------------------------
class ErroDeLeitura(Exception):
    """Falha ao falar com o servidor, já em português."""


def _conectar(s: Session):
    c = configuracao(s)
    if not c["usavel"]:
        raise ErroValidacao(
            "Falta configurar a caixa de entrada: servidor, usuário e senha. "
            "Enquanto isso, o agente não tem como ler o retorno da "
            "contabilidade.")
    senha = decifrar(_ler(s, "senha"))
    try:
        caixa = imaplib.IMAP4_SSL(c["servidor"], c["porta"], timeout=30)
        caixa.login(c["usuario"], senha or "")
        caixa.select(c["pasta"], readonly=False)
        return caixa
    except imaplib.IMAP4.error as e:
        raise ErroDeLeitura(
            f"O servidor recusou a conexão ou o login: {e}. Confira o "
            "endereço, o usuário e a senha — e, se a conta for Google, use "
            "uma senha de aplicativo.") from e
    except OSError as e:
        raise ErroDeLeitura(
            f"Não consegui falar com {c['servidor']}:{c['porta']} — {e}") from e


def testar(s: Session) -> dict[str, Any]:
    """Conecta, conta as não lidas e sai. É o que transforma "acho que
    configurei" em "está configurado"."""
    caixa = _conectar(s)
    try:
        ok, dados = caixa.search(None, "UNSEEN")
        quantas = len((dados[0] or b"").split()) if ok == "OK" else 0
        return {"conectou": True, "nao_lidas": quantas}
    finally:
        _fechar(caixa)


def _fechar(caixa) -> None:
    try:
        caixa.close()
        caixa.logout()
    except Exception:                                   # noqa: BLE001
        pass


# ---------------------------------------------------------------------------
# Ler a mensagem
# ---------------------------------------------------------------------------
def _texto_do_cabecalho(valor: Any) -> str:
    if not valor:
        return ""
    try:
        return str(make_header(decode_header(str(valor))))
    except Exception:                                   # noqa: BLE001
        return str(valor)


def _corpo_em_texto(msg: Message) -> str:
    """Só o texto, para procurar CPF. HTML entra sem as marcações."""
    partes = []
    for p in msg.walk() if msg.is_multipart() else [msg]:
        if p.get_content_maintype() != "text":
            continue
        try:
            bruto = p.get_payload(decode=True) or b""
            txt = bruto.decode(p.get_content_charset() or "utf-8", "replace")
        except Exception:                               # noqa: BLE001
            continue
        if p.get_content_subtype() == "html":
            txt = re.sub(r"<[^>]+>", " ", txt)
        partes.append(txt)
    return "\n".join(partes)[:20000]


def _anexos(msg: Message) -> list[dict[str, Any]]:
    saida = []
    for p in msg.walk():
        if p.get_content_maintype() == "multipart":
            continue
        nome = _texto_do_cabecalho(p.get_filename())
        disposicao = (p.get("Content-Disposition") or "").lower()
        if not nome and "attachment" not in disposicao:
            continue
        try:
            conteudo = p.get_payload(decode=True) or b""
        except Exception:                               # noqa: BLE001
            continue
        if not conteudo:
            continue
        saida.append({
            "nome": nome or "anexo",
            "mime": p.get_content_type(),
            "conteudo": conteudo,
            "grande": len(conteudo) > TETO_ANEXO,
        })
    return saida


# ---------------------------------------------------------------------------
# CASAR A MENSAGEM COM O QUE A ORIGINOU — três tentativas, nesta ordem
# ---------------------------------------------------------------------------
def casar(s: Session, *, in_reply_to: str, references: str, assunto: str,
          corpo: str) -> dict[str, Any]:
    """De quem é esta mensagem? Devolve `{pedido_id, devolucao_id, como, motivo}`.

    Quando não dá para saber COM CERTEZA, devolve vazio com o motivo escrito.
    Anexar a rescisão no pedido de férias é pior que não anexar nada.
    """
    ids = [x.strip() for x in
           re.split(r"[\s,]+", f"{in_reply_to} {references}") if x.strip()]
    if ids:
        linha = s.execute(text("""
            SELECT id FROM dp_pedidos
             WHERE message_id = ANY(:ids) ORDER BY id DESC LIMIT 1"""),
            {"ids": ids}).first()
        if linha:
            return {"pedido_id": linha.id, "como": "In-Reply-To"}

    m = MARCA_SOLICITACAO.search(assunto or "") or MARCA_SOLICITACAO.search(corpo or "")
    if m:
        # A marca fica no assunto que o ERP gravou; o mais novo com ela é o dono.
        linha = s.execute(text("""
            SELECT id FROM dp_pedidos WHERE assunto LIKE :m
             ORDER BY id DESC LIMIT 1"""), {"m": f"%[{m.group(1)}]%"}).first()
        if linha:
            return {"pedido_id": linha.id, "como": "número da solicitação no assunto"}
        return {"motivo": f"o assunto cita {m.group(1)}, que não tem e-mail aqui"}

    m = MARCA_PEDIDO.search(assunto or "") or MARCA_PEDIDO.search(corpo or "")
    if m:
        linha = s.execute(text("SELECT id FROM dp_pedidos WHERE numero = :n"),
                          {"n": m.group(1)}).first()
        if linha:
            return {"pedido_id": linha.id, "como": "número no assunto"}
        return {"motivo": f"o assunto cita {m.group(1)}, que não existe aqui"}

    d = MARCA_DEVOLUCAO.search(assunto or "")
    if d:
        linha = s.execute(text("SELECT id FROM dp_devolucoes WHERE numero = :n"),
                          {"n": d.group(1)}).first()
        if linha:
            return {"devolucao_id": linha.id, "como": "número da devolução"}

    cpfs = {SO_DIGITOS.sub("", x) for x in
            CPF_NO_TEXTO.findall(f"{assunto}\n{corpo}")}
    cpfs = {c for c in cpfs if len(c) == 11}
    if cpfs:
        linhas = s.execute(text("""
            SELECT p.id, c.nome FROM dp_pedidos p
              JOIN colaboradores c ON c.id = p.colaborador_id
             WHERE c.cpf = ANY(:cpfs)
               AND p.situacao IN ('ENVIADO', 'COBRADO')"""),
            {"cpfs": list(cpfs)}).mappings().all()
        if len(linhas) == 1:
            return {"pedido_id": linhas[0]["id"], "como": "CPF no texto"}
        if len(linhas) > 1:
            return {"motivo": (f"o CPF casa com {len(linhas)} pedidos abertos "
                               "desta pessoa — não escolho: anexar no pedido "
                               "errado é pior que não anexar")}
    return {"motivo": "não achei a que pedido esta mensagem responde"}


# ---------------------------------------------------------------------------
# AS NOVAS, A PASTA DO AGENTE E O TEXTO GUARDADO (26/11/2026)
# ---------------------------------------------------------------------------
_COLUNA_CORPO: dict[str, bool] = {}


def _tem_coluna_corpo(s: Session) -> bool:
    """A migração 129 pode não estar aplicada (o código sobe antes do botão)."""
    if "ok" not in _COLUNA_CORPO:
        _COLUNA_CORPO["ok"] = bool(s.execute(text(
            "SELECT 1 FROM information_schema.columns WHERE table_name = "
            "'email_entrada_mensagens' AND column_name = 'corpo'")).first())
    return _COLUNA_CORPO["ok"]


def _so_as_novas(s: Session, caixa, uids: list[bytes]) -> list[bytes]:
    """Das mensagens do período, as que o sistema ainda não viu — pelo Message-ID, lido do
    cabeçalho SEM abrir a mensagem (PEEK). Uma ida ao servidor para todas."""
    if not uids:
        return []
    ok, dados = caixa.uid("FETCH", b",".join(uids),
                          "(BODY.PEEK[HEADER.FIELDS (MESSAGE-ID)])")
    if ok != "OK":
        return uids
    por_uid: dict[bytes, str] = {}
    for parte in dados or []:
        if not isinstance(parte, tuple):
            continue
        m = re.search(rb"UID (\d+)", parte[0] or b"")
        if not m:
            continue
        cab = email.message_from_bytes(parte[1] or b"")
        por_uid[m.group(1)] = (cab.get("Message-ID") or "").strip()
    ids = [x for x in por_uid.values() if x]
    vistos: set[str] = set()
    if ids:
        vistos = {r[0] for r in s.execute(text(
            "SELECT message_id FROM email_entrada_mensagens WHERE message_id = ANY(:i) "
            "UNION SELECT message_id FROM envios_email WHERE message_id = ANY(:i)"),
            {"i": ids}).all()}
    return [u for u in uids if por_uid.get(u, "") not in vistos or not por_uid.get(u)]


def _nome_da_pasta_do_agente(caixa) -> str:
    """O nome da pasta como o servidor a escreve: na Locaweb as pastas são
    filhas da caixa de entrada ("INBOX.enviadas"), então a do agente vira
    "INBOX.Agente"; em servidor sem esse prefixo, "Agente"."""
    try:
        ok, linhas = caixa.list()
    except Exception:                                   # noqa: BLE001
        ok, linhas = "NO", []
    delim, filhas_da_inbox = ".", False
    for l in linhas or []:
        txt = l.decode("utf-8", "replace") if isinstance(l, bytes) else str(l)
        m = re.match(r'\(([^)]*)\)\s+"?([^"\s]+|NIL)"?\s+"?(.+?)"?$', txt)
        if not m:
            continue
        if m.group(2) not in ("NIL", ""):
            delim = m.group(2)
        if m.group(3).upper().startswith("INBOX" + delim):
            filhas_da_inbox = True
    return f"INBOX{delim}{PASTA_DO_AGENTE}" if filhas_da_inbox else PASTA_DO_AGENTE


def _mover(caixa, conjunto: bytes, pasta: str) -> str:
    """Move de verdade. Devolve a pasta, ou "" se o servidor não deixou.

    ⚑ 30/11/2026 — o e-mail da rescisão ficou na entrada, lido, com a pasta
    criada e vazia. A causa: perguntávamos ao servidor se ele sabe MOVER antes
    do login (a lista que o `imaplib` guarda é a da conexão), e muitos
    servidores só contam isso depois de entrar na conta. Agora não se pergunta:
    tenta MOVE; recusado, copia para a pasta e apaga da entrada SÓ as
    mensagens copiadas (UID EXPUNGE). Ele: *"o e-mail não foi movido para a
    pasta agente"*.
    """
    try:
        ok, _ = caixa.uid("MOVE", conjunto, pasta)
        if ok == "OK":
            return pasta
    except Exception:                                   # noqa: BLE001
        pass
    try:
        ok, _ = caixa.uid("COPY", conjunto, pasta)
        if ok != "OK":
            return ""
        caixa.uid("STORE", conjunto, "+FLAGS", "(\\Deleted)")
        try:
            ok, _ = caixa.uid("EXPUNGE", conjunto)
        except Exception:                               # noqa: BLE001
            ok = "NO"
        if ok != "OK":
            # Sem UID EXPUNGE, o EXPUNGE comum. Ele apaga de vez o que estiver
            # marcado como apagado na entrada — que, num webmail, é o que já
            # foi para a lixeira.
            caixa.expunge()
        return pasta
    except Exception:                                   # noqa: BLE001
        logger.warning("ERP/caixa: não consegui mover para %s", pasta, exc_info=True)
        return ""


def _mover_as_que_ficaram(s: Session, caixa, desde: str) -> int:
    """As mensagens que JÁ casaram mas ficaram na entrada (antes do conserto de
    30/11/2026, ou com o servidor fora na hora) vão para a pasta agora. Só
    procura no servidor se o banco disser que há alguma."""
    if not _tem_coluna_corpo(s):
        return 0
    ids = [r[0] for r in s.execute(text("""
        SELECT message_id FROM email_entrada_mensagens
         WHERE movida_para IS NULL AND (pedido_id IS NOT NULL OR devolucao_id IS NOT NULL)
           AND processado_em > now() - interval '30 days'""")).all()]
    if not ids:
        return 0
    ok, dados = caixa.uid("SEARCH", None, "SINCE", desde)
    uids = (dados[0] or b"").split() if ok == "OK" else []
    if not uids:
        return 0
    ok, dados = caixa.uid("FETCH", b",".join(uids), "(BODY.PEEK[HEADER.FIELDS (MESSAGE-ID)])")
    achados: dict[bytes, str] = {}
    for parte in dados or []:
        if isinstance(parte, tuple):
            m = re.search(rb"UID (\d+)", parte[0] or b"")
            mid = (email.message_from_bytes(parte[1] or b"").get("Message-ID") or "").strip()
            if m and mid in ids:
                achados[m.group(1)] = mid
    if not achados:
        return 0
    pasta = _nome_da_pasta_do_agente(caixa)
    try:
        caixa.create(pasta)
    except Exception:                                   # noqa: BLE001
        pass
    conjunto = b",".join(achados)
    try:
        caixa.uid("STORE", conjunto, "+FLAGS", "(\\Seen)")
    except Exception:                                   # noqa: BLE001
        pass
    if not _mover(caixa, conjunto, pasta):
        return 0
    s.execute(text("UPDATE email_entrada_mensagens SET movida_para = :p "
                   "WHERE message_id = ANY(:i)"), {"p": pasta, "i": list(achados.values())})
    return len(achados)


def _mover_para_a_pasta_do_agente(s: Session, caixa, uids: list[bytes]) -> str:
    """Leva para a pasta do agente, lidas, as mensagens que casaram. Cria a
    pasta na primeira vez. Se o servidor não souber mover, ao menos marca como
    lidas — e diz isso no relatório."""
    pasta = _nome_da_pasta_do_agente(caixa)
    conjunto = b",".join(uids)
    try:
        caixa.create(pasta)                     # já existir não é erro que importe
    except Exception:                                   # noqa: BLE001
        pass
    try:
        caixa.subscribe(pasta)                  # para o webmail mostrar a pasta
    except Exception:                                   # noqa: BLE001
        pass
    try:
        caixa.uid("STORE", conjunto, "+FLAGS", "(\\Seen)")
    except Exception:                                   # noqa: BLE001
        pass
    movida = _mover(caixa, conjunto, pasta)
    if movida and _tem_coluna_corpo(s):
        s.execute(text("UPDATE email_entrada_mensagens SET movida_para = :p "
                       "WHERE movida_para IS NULL AND processado_em > now() - interval '1 hour' "
                       "AND (pedido_id IS NOT NULL OR devolucao_id IS NOT NULL)"), {"p": movida})
    return movida or "não movidas (o servidor não aceitou) — ficaram lidas na entrada"


# ---------------------------------------------------------------------------
# A RODADA: ler, casar, arquivar, conferir
# ---------------------------------------------------------------------------
def rodada(s: Session, usuario: Optional[Usuario] = None, *,
           gravar: bool = True, teto: Optional[int] = None) -> dict[str, Any]:
    """Lê as mensagens dos últimos dias (lidas ou não), casa cada uma e entrega o retorno ao pedido.

    `gravar=False` só olha e conta — é o botão "conferir" da tela, para ver o
    que ele FARIA antes de deixá-lo mexer em pedido nenhum.

    Mensagem já processada é pulada pelo Message-ID: processar duas vezes
    significaria dois documentos iguais no Drive e dois eventos "respondido" no
    mesmo pedido.
    """
    from app.apps.erp.core import contabilidade as svc_ct

    conf = configuracao(s)
    if not conf["usavel"]:
        return {"ligado": False, "erro": "a caixa de entrada não está configurada"}

    caixa = _conectar(s)
    rel: dict[str, Any] = {
        "ligado": True, "gravou": gravar, "olhou": 0, "casadas": 0,
        "sem_dono": 0, "sem_anexo": 0, "repetidas": 0, "arquivados": 0,
        "mensagens": [], "erros": [],
    }
    # ⚑ 26/11/2026 — LER SEM MARCAR COMO LIDA, E SÓ O QUE É NOVO. O dono:
    # *"quando a gente coloca ler, ele está lendo toda a caixa de e-mail. Só
    # que outros e-mails que não tem nada a ver com os assuntos, ele está
    # deixando lido. (…) Olha o perigo disso."* Antes: a busca pegava as 40
    # primeiras não lidas e o download (RFC822) as marcava como lidas — todas,
    # inclusive as que não tinham nada a ver com o DP.
    # Agora: (1) olha só os últimos 30 dias; (2) lê o cabeçalho de todas sem
    # abrir e descarta as já vistas (senão as que não casam, que ficam não
    # lidas, tomariam as 40 vagas para sempre); (3) baixa o resto com PEEK,
    # que não marca nada; (4) só o que CASOU com um pedido vai para a pasta
    # "Agente", lido. O resto fica onde estava, não lido, para o DP.
    para_a_pasta: list[bytes] = []
    try:
        from datetime import date, timedelta
        # ⚑ 31/12/2026 — A RECUPERAÇÃO DE 90 DIAS, UMA VEZ. Pedido do dono depois do conserto da busca: as
        # respostas abertas no webmail antes da rodada ficaram para trás, e as de 30 a 90 dias não voltariam
        # sozinhas. Enquanto a marca `CHAVE_RECUPERACAO` não existir, a janela é de 90 dias; a rodada que olhar
        # a janela toda e não achar mais nada novo grava a marca, e daí em diante volta aos 30. Ele aceitou o
        # risco: um papel que o DP já anexou à mão pode aparecer de novo no pedido.
        recuperando = gravar and _ler(s, CHAVE_RECUPERACAO) in (None, "")
        dias = DIAS_DA_RECUPERACAO if recuperando else DIAS_OLHADOS
        rel["janela_dias"] = dias
        desde = (date.today() - timedelta(days=dias)).strftime("%d-%b-%Y")
        # ⚑ 31/12/2026 — LIDA OU NÃO, TANTO FAZ: o que decide é o REGISTRO DO SISTEMA. Até aqui a busca pedia
        # só as NÃO LIDAS, e isso escondia a resposta da contabilidade que alguém do DP abrisse no webmail antes
        # da rodada: ficava lida, e o agente nunca mais a via — sem erro nenhum. O dono, ao saber: *"isso aí é
        # grave. O agente tem que ler o e-mail mesmo que esteja lido. Ele tem que saber o que é que ele leu, o
        # que é que ele não leu, e descarta."* É exatamente o que `_so_as_novas` faz pelo Message-ID guardado em
        # `email_entrada_mensagens` (toda mensagem processada fica lá, casada ou não). A marca de "lida" do
        # servidor é da pessoa; o agente não a usa para nada e continua não mexendo nela no que não é dele.
        ok, dados = caixa.uid("SEARCH", None, "SINCE", desde)
        if ok != "OK":
            return {**rel, "erro": "o servidor não respondeu à busca"}
        novas = _so_as_novas(s, caixa, (dados[0] or b"").split())
        # na recuperação a caixa pode ter centenas de lidas para trás: rodada maior, para zerar em poucos dias
        uids = novas[:(teto or (TETO_DA_RECUPERACAO if recuperando else TETO_MENSAGENS))]
        if recuperando and not novas:
            _gravar(s, CHAVE_RECUPERACAO, date.today().isoformat())
            rel["recuperacao_concluida"] = True
        for uid in uids:
            rel["olhou"] += 1
            try:
                if _uma_mensagem(s, caixa, uid, rel, usuario, gravar, svc_ct):
                    para_a_pasta.append(uid)
            except Exception as e:                      # noqa: BLE001
                logger.exception("ERP/caixa: falha numa mensagem")
                rel["erros"].append(str(e))
        if gravar and para_a_pasta:
            rel["pasta_do_agente"] = _mover_para_a_pasta_do_agente(s, caixa, para_a_pasta)
        if gravar:
            try:
                rel["movidas_atrasadas"] = _mover_as_que_ficaram(s, caixa, desde)
            except Exception:                           # noqa: BLE001
                logger.warning("ERP/caixa: não movi as que tinham ficado", exc_info=True)
    finally:
        _fechar(caixa)
    logger.info("ERP/caixa: %d mensagens, %d casadas, %d sem dono, %d anexos "
                "arquivados (%s)", rel["olhou"], rel["casadas"],
                rel["sem_dono"], rel["arquivados"],
                "gravado" if gravar else "simulação")
    return rel


def _uma_mensagem(s: Session, caixa, num: bytes, rel: dict[str, Any],
                  usuario: Optional[Usuario], gravar: bool, svc_ct) -> bool:
    """Devolve True quando a mensagem casou com um pedido (e vai para a pasta
    do agente). `num` é o UID da mensagem."""
    ok, bruto = caixa.uid("FETCH", num, "(BODY.PEEK[])")       # PEEK: não marca lida
    bruto = [x for x in (bruto or []) if isinstance(x, tuple)]
    if ok != "OK" or not bruto:
        rel["erros"].append("não consegui baixar uma das mensagens")
        return False
    msg = email.message_from_bytes(bruto[0][1])
    mid = (msg.get("Message-ID") or "").strip()
    assunto = _texto_do_cabecalho(msg.get("Subject"))
    de = _texto_do_cabecalho(msg.get("From"))
    if not mid:
        # Sem Message-ID não há como garantir que não vai ser processada de
        # novo. Gerar um nosso aqui seria pior: na próxima rodada seria outro.
        mid = f"<sem-id-{assunto[:40]}-{de[:40]}>"
    if s.execute(text("SELECT 1 FROM email_entrada_mensagens "
                      "WHERE message_id = :m"), {"m": mid}).first():
        rel["repetidas"] += 1
        return False
    # ⚑ A CÓPIA DO QUE O PRÓPRIO ERP MANDOU NÃO É RESPOSTA (23/11/2026). Desde
    # que o envio guarda cópia em "Enviados", uma caixa mal apontada (ou um
    # provedor que joga o enviado na entrada) traria o nosso e-mail de volta —
    # com a marca do pedido no assunto — e ele seria lido como o retorno da
    # contabilidade.
    if s.execute(text("SELECT 1 FROM envios_email WHERE message_id = :m"),
                 {"m": mid}).first():
        rel["repetidas"] += 1
        return False

    corpo = _corpo_em_texto(msg)
    anexos = _anexos(msg)
    achado = casar(s, in_reply_to=msg.get("In-Reply-To") or "",
                   references=msg.get("References") or "",
                   assunto=assunto, corpo=corpo)
    quando = None
    try:
        quando = parsedate_to_datetime(msg.get("Date")) if msg.get("Date") else None
    except Exception:                                   # noqa: BLE001
        quando = None

    situacao, motivo, arquivados = "LIDA", achado.get("motivo"), 0
    if not achado.get("pedido_id") and not achado.get("devolucao_id"):
        situacao = "SEM_DONO"
        rel["sem_dono"] += 1
    elif not [a for a in anexos if not a["grande"]]:
        # Casou, mas não trouxe documento. É resposta de texto ("estamos
        # providenciando") — e isso NÃO é o retorno: o pedido continua
        # esperando, e dizer o contrário fecharia o ciclo cedo.
        situacao = "SEM_ANEXO"
        motivo = "a mensagem casou com o pedido mas não trouxe anexo"
        rel["sem_anexo"] += 1
        if gravar and achado.get("pedido_id"):
            svc_ct._evento(s, achado["pedido_id"], "RESPOSTA_SEM_ANEXO",
                           f"a contabilidade respondeu ({de}) sem anexar o "
                           "documento — o pedido continua esperando",
                           {"assunto": assunto}, usuario, True)
    else:
        situacao = "CASADA"
        rel["casadas"] += 1
        if gravar:
            arquivados = _entregar_anexos(s, achado, anexos, de, assunto,
                                          usuario, svc_ct, corpo=corpo)
            rel["arquivados"] += arquivados

    casou = bool(achado.get("pedido_id") or achado.get("devolucao_id"))
    if gravar:
        # O TEXTO DA RESPOSTA FICA GUARDADO (26/11/2026, migração 129): é o que o
        # pedido mostra — "não vê o que é que a contabilidade respondeu".
        com_corpo = _tem_coluna_corpo(s)
        s.execute(text(f"""
            INSERT INTO email_entrada_mensagens
                (message_id, de, assunto, recebido_em, pedido_id, devolucao_id,
                 situacao, motivo, anexos, arquivados{", corpo" if com_corpo else ""})
            VALUES (:m, :de, :a, :q, :p, :d, :s, :mo, :n, :ar{", :c" if com_corpo else ""})
            ON CONFLICT (message_id) DO NOTHING"""),
            {"m": mid, "de": de, "a": assunto, "q": quando,
             "p": achado.get("pedido_id"), "d": achado.get("devolucao_id"),
             "s": situacao, "mo": motivo, "n": len(anexos), "ar": arquivados,
             "c": (corpo or "")[:20000]})
        # A que NÃO casou fica como estava: não lida, na caixa de entrada — é do
        # DP. A que casou vai, lida, para a pasta do agente (no fim da rodada).
    rel["mensagens"].append({"de": de, "assunto": assunto,
                             "situacao": situacao, "motivo": motivo,
                             "anexos": len(anexos), "arquivados": arquivados,
                             "como": achado.get("como", "")})
    return casou


def _entregar_anexos(s: Session, achado: dict[str, Any],
                     anexos: list[dict[str, Any]], de: str, assunto: str,
                     usuario: Optional[Usuario], svc_ct, *, corpo: str = "") -> int:
    """Arquiva no Drive, com o TIPO que o pedido espera, e confere o retorno.

    O tipo vem do pedido, não do nome do arquivo: "doc1.pdf" não diz nada, e o
    pedido sabe exatamente o que estava esperando.
    """
    from app.apps.erp.core.arquivo import service as svc_arq

    quantos, primeiro_id, primeiro = 0, None, None
    aviso_id, aviso = None, None
    desligamento = False
    todos: list[tuple[int, bytes, str]] = []
    if achado.get("pedido_id"):
        p = svc_ct.ler(s, achado["pedido_id"])
        desligamento = p["template"] == "DESLIGAMENTO"
        tipo = p.get("documento_esperado") or "DOC-PESSOA-OUTRO"
        dono = {"colaborador_id": p["colaborador_id"]}
        referencia = f"{p['numero']} — retorno da contabilidade"
        # ⚑ 30/11/2026 — O NOME ORIGINAL ENTRA NO NOME DO ARQUIVO. Ele: *"os 4
        # arquivos que estavam anexos ao e-mail (…) a nomenclatura original se
        # perdeu e a gente não sabe nem do que é que se trata."* Os quatro
        # ganhavam o mesmo nome padronizado (tipo + pessoa + pedido).
    else:
        linha = s.execute(text("""
            SELECT colaborador_id, documento_esperado, numero
              FROM dp_devolucoes WHERE id = :d"""),
            {"d": achado["devolucao_id"]}).mappings().first()
        tipo = (linha or {}).get("documento_esperado") or "DOC-PESSOA-OUTRO"
        dono = {"colaborador_id": (linha or {}).get("colaborador_id")}
        referencia = f"{(linha or {}).get('numero', '')} — devolvido"

    for a in anexos:
        if a["grande"]:
            continue
        if a["mime"] not in TIPOS_QUE_ENTRAM:
            # Assinatura de imagem, ícone de rodapé e logotipo do e-mail vêm
            # como anexo. Arquivar isso enche o Drive de lixo com cara de
            # documento.
            continue
        # ⚑ 30/12/2026 — no desligamento, o AVISO PRÉVIO que volta junto (ou
        # sozinho) é arquivado como aviso, e não como a rescisão esperada.
        e_aviso = desligamento and svc_ct.e_so_o_aviso(a["nome"])
        try:
            original = (a["nome"] or "").rsplit(".", 1)[0][:60]
            d = svc_arq.arquivar(
                s, a["conteudo"], a["nome"],
                tipo_codigo="AVISO-PREVIO" if e_aviso else tipo, **dono,
                referencia=f"{referencia} — {original}" if original else referencia,
                origem="EMAIL",
                observacao=f"recebido de {de} — assunto: {assunto}",
                usuario=usuario)
            quantos += 1
            todos.append((d.id, a["conteudo"], a["nome"] or ""))
            if e_aviso:
                if aviso_id is None:
                    aviso_id, aviso = d.id, a
            elif primeiro_id is None:
                primeiro_id, primeiro = d.id, a
        except ErroValidacao as e:
            logger.warning("ERP/caixa: não arquivei %s — %s", a["nome"], e)

    if achado.get("pedido_id") and desligamento and todos:
        # ⚑ 30/12/2026 — a resposta da rescisão é lida INTEIRA: todos os
        # anexos, com o texto do e-mail (`conferencia_retorno`).
        from app.apps.erp.core import conferencia_retorno
        conferencia_retorno.conferir_resposta_da_rescisao(
            s, achado["pedido_id"], todos, corpo, usuario)
        return quantos
    if achado.get("pedido_id") and primeiro_id is None and aviso_id:
        # Só o aviso voltou: o pedido continua esperando a rescisão.
        primeiro_id, primeiro = aviso_id, aviso
    if achado.get("pedido_id") and primeiro_id:
        # O RETORNO CHEGOU. A conferência roda com o que o documento trouxer —
        # e, por enquanto, isso é vazio: a leitura do CONTEÚDO é a rotina de
        # conferência do agente, e ela é a última do desenho. Sem ela, o pedido
        # fica RESPONDIDO **sem conferência**, e a tela diz isso.
        # 26/11/2026: o agente LÊ o documento e, se bate, conclui — ver
        # `conferencia_retorno` (a rotina "conferencia" decide se ele age).
        from app.apps.erp.core import conferencia_retorno
        conferencia_retorno.conferir_e_talvez_concluir(
            s, achado["pedido_id"], primeiro_id, primeiro["conteudo"],
            primeiro["nome"], usuario)
    elif achado.get("devolucao_id") and primeiro_id:
        s.execute(text("""
            UPDATE dp_devolucoes
               SET situacao = 'DEVOLVIDA', documento_id = :doc,
                   devolvido_em = now() WHERE id = :d"""),
            {"doc": primeiro_id, "d": achado["devolucao_id"]})
    return quantos
