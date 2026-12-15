# -*- coding: utf-8 -*-
"""
ENCAMINHAMENTO DE COMPROVANTES (02/12/2026) — a cópia do comprovante para
quem acompanha a obra.

O dono: *"para algumas obras específicas, eu gostaria de que toda vida que
fosse encaminhado um comprovante (…) esse comprovante também fosse enviado
pelo WhatsApp para um determinado grupo. (…) eu posso colocar uma pessoa, um
colaborador cadastrado, esse colaborador cadastrado eu selecionar entre
Telegram e WhatsApp. Eu posso adicionar um usuário qualquer com nome e
telefone, ou eu posso adicionar um grupo do WhatsApp."*

COMO FUNCIONA
  A baixa de comprovantes (BaixaBradesco), no momento em que manda o
  comprovante a quem pediu a SP, chama `encaminhar(...)` com o número da SP,
  os centros de custo, o texto e o link do PDF. Daqui:
    1. os centros de custo viram OBRAS do ERP (código ou nome — a mesma régua
       do importador do Pipefy);
    2. cada destinatário ativo que acompanha alguma dessas obras recebe UMA
       mensagem: o PDF com o texto do pagamento na legenda (sem link, só o
       texto). Uma mensagem, e não duas, para gastar metade do teto do
       WhatsApp e não encher o grupo;
    3. a cópia de cada SP para cada destinatário fica anotada
       (`comprovante_copias`): processar o mesmo comprovante de novo não manda
       de novo.

⚑ O CADASTRO É POR DESTINATÁRIO, com as obras dele (recomendação aceita pelo
dono): "o grupo da obra X recebe das obras A e B". A tela filtra por obra para
responder o contrário ("quem recebe da obra A?").

⚑ POR QUE O ENVIO NÃO PASSA PELO `notificador.notificar`: ele limpa o destino
para só dígitos, e o ID de grupo do WhatsApp termina em "-group". Aqui se usam
as mesmas peças de baixo (`_wa_enviar_*`, `_tg_notificar`) com o destino
intacto — e o mesmo registro, o mesmo teto e a mesma trava de desligados.

⚑ O TIPO "Cópia de comprovante para a obra" na aba Tipos e canais é o
INTERRUPTOR: Desligado para tudo; "Só Telegram" deixa de mandar para os
destinatários de WhatsApp, e vice-versa. O canal de CADA destinatário é
escolhido aqui, no cadastro dele.

CUSTO: por comprovante, uma leitura do banco para achar as obras e os
destinatários; por destinatário, UMA mensagem (Telegram ou WhatsApp).
Comprovante de obra sem destinatário não custa nada além da leitura.
"""
from __future__ import annotations

import logging
import re
from typing import Optional

from . import core, db, telegram_cadastro as tc

logger = logging.getLogger("mensageria.comprovantes")

TIPO = "baixa.comprovante_copia"
TIPOS = ("COLABORADOR", "PESSOA", "GRUPO")
CANAIS = ("TELEGRAM", "WHATSAPP")


# ---------------------------------------------------------------------------
# A tabela existe? (o código chega ao Render antes do botão da migração 135)
# ---------------------------------------------------------------------------
def instalado(conn) -> bool:
    return bool(db.um(conn, "SELECT to_regclass('mensageria.comprovante_destinos') IS NOT NULL AS ok")["ok"])


# ---------------------------------------------------------------------------
# O ID do grupo do WhatsApp
# ---------------------------------------------------------------------------
_GRUPO = re.compile(r"^\d{10,25}(-group|-\d{6,12})$")


def normalizar_grupo(bruto: str) -> str:
    """Aceita o ID como o Z-API mostra ("120363012345678901-group"), o antigo
    ("558599990000-1612345678") e o "@g.us" de outras ferramentas."""
    g = re.sub(r"\s+", "", str(bruto or "")).lower()
    if g.endswith("@g.us"):
        g = g[:-5]
        g = g if "-" in g else g + "-group"
    if not _GRUPO.match(g):
        raise ValueError("o ID do grupo não tem a cara de um ID de grupo do WhatsApp — "
                         "ele termina em \"-group\", ex.: 120363012345678901-group")
    return g


# ---------------------------------------------------------------------------
# O CADASTRO
# ---------------------------------------------------------------------------
def _obras_validas(conn, obras) -> list[int]:
    try:
        ids = sorted({int(o) for o in (obras or [])})
    except (TypeError, ValueError):
        raise ValueError("obra inválida")
    if not ids:
        raise ValueError("escolha pelo menos uma obra")
    achadas = {r["id"] for r in db.todos(conn, "SELECT id FROM public.obras WHERE id = ANY(:i)", i=ids)}
    if achadas != set(ids):
        raise ValueError("obra não encontrada")
    return ids


def salvar(conn, dados: dict, por: str = "") -> dict:
    """Cria (sem `id`) ou altera (com `id`) um destinatário. Devolve a linha."""
    tipo = str(dados.get("tipo") or "").upper()
    if tipo not in TIPOS:
        raise ValueError("escolha: colaborador, pessoa de fora ou grupo do WhatsApp")
    obras = _obras_validas(conn, dados.get("obras"))
    nome = re.sub(r"\s+", " ", str(dados.get("nome") or "")).strip()[:200]
    colaborador_id, destino, canal = None, "", "WHATSAPP"
    if tipo == "COLABORADOR":
        try:
            colaborador_id = int(dados.get("colaborador_id"))
        except (TypeError, ValueError):
            raise ValueError("escolha o colaborador na lista")
        c = db.um(conn, "SELECT id, nome, telefone, situacao FROM public.colaboradores WHERE id = :i",
                  i=colaborador_id)
        if not c:
            raise ValueError("colaborador não encontrado")
        if (c["situacao"] or "") == "DESLIGADO":
            raise ValueError(f"{c['nome']} foi desligado da empresa")
        canal = str(dados.get("canal") or "").upper()
        if canal not in CANAIS:
            raise ValueError("escolha Telegram ou WhatsApp para o colaborador")
        if canal == "WHATSAPP" and len(tc.digitos(tc.telefone_canonico(c["telefone"]))) < 12:
            raise ValueError(f"o telefone de {c['nome']} no cadastro está vazio ou sem DDD — "
                             "o DP completa em Pessoal › Colaboradores")
        nome = (c["nome"] or "").strip()
    elif tipo == "PESSOA":
        if not nome:
            raise ValueError("escreva o nome da pessoa")
        destino = tc.telefone_canonico(dados.get("telefone") or "")
        if len(destino) not in (12, 13):
            raise ValueError("o telefone precisa do DDD, ex.: (85) 99999-0000")
    else:
        if not nome:
            raise ValueError("escreva o nome do grupo")
        destino = normalizar_grupo(dados.get("destino") or "")

    ident = dados.get("id")
    if ident:
        n = db.executar(conn, """
            UPDATE mensageria.comprovante_destinos
               SET tipo = :t, colaborador_id = :c, canal = :k, nome = :n, destino = :d, obras = :o,
                   ativo = :a, atualizado_por = :p, atualizado_em = now()
             WHERE id = :id""", t=tipo, c=colaborador_id, k=canal, n=nome, d=destino, o=obras,
                        a=bool(dados.get("ativo", True)), p=(por or "")[:120], id=int(ident))
        if not n:
            raise LookupError("destinatário não encontrado")
        novo_id = int(ident)
    else:
        novo_id = db.um(conn, """
            INSERT INTO mensageria.comprovante_destinos
                   (tipo, colaborador_id, canal, nome, destino, obras, criado_por, atualizado_por)
            VALUES (:t, :c, :k, :n, :d, :o, :p, :p) RETURNING id""",
                        t=tipo, c=colaborador_id, k=canal, n=nome, d=destino, o=obras,
                        p=(por or "")[:120])["id"]
    logger.info("Mensagens: destinatário de comprovante %s (%s) gravado por %s", nome, tipo, por)
    return next(d for d in listar(conn) if d["id"] == novo_id)


def remover(conn, ident: int, por: str = "") -> None:
    n = db.executar(conn, "DELETE FROM mensageria.comprovante_destinos WHERE id = :i", i=int(ident))
    if not n:
        raise LookupError("destinatário não encontrado")
    logger.info("Mensagens: destinatário de comprovante %s removido por %s", ident, por)


def listar(conn, *, obra_id: Optional[int] = None) -> list[dict]:
    """Os destinatários, com o rótulo das obras, o telefone/Telegram de quem é
    colaborador e as cópias dos últimos 30 dias."""
    from app.apps.erp.core.comum.rotulos import rotulo_da_obra
    linhas = db.todos(conn, """
        SELECT d.*, c.telefone AS colab_telefone, c.cpf AS colab_cpf, c.situacao AS colab_situacao,
               (SELECT count(*) FROM mensageria.comprovante_copias x
                 WHERE x.destino_id = d.id AND x.criado_em > now() - interval '30 days') AS copias_30d,
               (SELECT max(criado_em) FROM mensageria.comprovante_copias x WHERE x.destino_id = d.id) AS ultima_copia
          FROM mensageria.comprovante_destinos d
          LEFT JOIN public.colaboradores c ON c.id = d.colaborador_id
         WHERE (CAST(:o AS INTEGER) IS NULL OR CAST(:o AS INTEGER) = ANY(d.obras))
         ORDER BY d.nome""", o=obra_id)
    todas = {o["id"]: o for o in db.todos(conn, "SELECT id, codigo, nome FROM public.obras")}
    for l in linhas:
        l["obras_rotulo"] = [{"id": i, "rotulo": rotulo_da_obra(todas[i]["codigo"], todas[i]["nome"])}
                             for i in l["obras"] if i in todas]
        if l["tipo"] == "COLABORADOR":
            l["destino"] = (tc.telefone_canonico(l["colab_telefone"]) if l["canal"] == "WHATSAPP"
                            else (tc.chat_id_de(conn, telefone=l["colab_telefone"], cpf=l["colab_cpf"]) or ""))
            l["sem_destino"] = not l["destino"]
        else:
            l["sem_destino"] = False
        for k in ("colab_cpf",):
            l.pop(k, None)
    return linhas


# ---------------------------------------------------------------------------
# DO CENTRO DE CUSTO À OBRA
# ---------------------------------------------------------------------------
def _limpo(cc: str) -> str:
    return re.sub(r"\s+", " ", str(cc or "").strip().strip("[]\"'")).strip()


def obras_dos_centros(conn, centros: list[str]) -> list[int]:
    """Os centros de custo da SP (texto do Pipefy) viram obras do ERP: pelo
    código, pelo nome igual, ou pelo nome contendo o texto — este último só
    quando aponta UMA obra (texto curto que casa com três obras não é obra
    nenhuma). "123 - NOME" tenta também cada pedaço."""
    ids: list[int] = []
    # Uma célula da SPsBD pode trazer várias obras ("OBRA1, OBRA2" / ";" / "/")
    # — o mesmo separador que o Análise de SPs usa (`SEPARADOR_DE_OBRAS`).
    separados = [p for cc in (centros or []) for p in re.split(r"\s*[,;/]\s*", _limpo(cc)) if p.strip()]
    for cc in separados:
        alvo = _limpo(cc)
        if not alvo:
            continue
        candidatos = [alvo] + [p.strip() for p in alvo.split(" - ") if p.strip() and p.strip() != alvo]
        achou = None
        for a in candidatos:
            r = db.um(conn, "SELECT id FROM public.obras WHERE upper(codigo) = upper(:a) LIMIT 1", a=a) \
                or db.um(conn, "SELECT id FROM public.obras WHERE lower(nome) = lower(:a) LIMIT 1", a=a)
            if not r and len(a) >= 6:      # palavra curta ("obra", "adm") não vira obra por pedaço
                varias = db.todos(conn, "SELECT id FROM public.obras WHERE nome ILIKE :a LIMIT 2", a=f"%{a}%")
                r = varias[0] if len(varias) == 1 else None
            if r:
                achou = r["id"]
                break
        if achou and achou not in ids:
            ids.append(achou)
    return ids


def destinos_das_obras(conn, obra_ids: list[int]) -> list[dict]:
    if not obra_ids:
        return []
    return [d for d in listar(conn) if d["ativo"] and set(d["obras"]) & set(obra_ids)]


# ---------------------------------------------------------------------------
# O ENVIO
# ---------------------------------------------------------------------------
def encaminhar(*, sp: str, centros: list[str], mensagem: str, arquivo_url: str = "",
               nome_arquivo: str = "", comprovante: str = "") -> dict:
    """O ponto de entrada da baixa de comprovantes. Nunca levanta.

    ⚑ AGORA, E NÃO EM SEGUNDO PLANO (10/12/2026). A primeira versão mandava a
    cópia numa thread de fundo, "para não atrasar a baixa". Mas a baixa feita
    pela tela de Comprovantes do Análise de SPs roda num PROCESSO SEPARADO
    (`analisesps/executar_sync.py`), que ENCERRA ao terminar o lote — e thread
    de fundo morre junto com o processo, sem deixar rastro. O dono viu o
    efeito sem saber a causa: *"no grupo (…) não chega tudo. Uns chegam, outros
    não chegam."* Chegavam os de SPs que ficaram no meio do lote (deu tempo);
    sumiam os do fim. Custo de fazer agora: alguns segundos por destinatário
    na baixa — a mesma espera do aviso a quem pediu a SP, que sempre foi assim.

    `comprovante` (a impressão digital do PDF) entra na trava de repetição:
    SP paga em mais de um comprovante (parcelas) manda a cópia de cada um."""
    return _encaminhar_agora(sp=sp, centros=centros, mensagem=mensagem, arquivo_url=arquivo_url,
                             nome_arquivo=nome_arquivo, comprovante=comprovante)


# Os centros de custo que NÃO viraram obra, para a tela mostrar (10/12/2026).
# Antes, uma SP cujo centro de custo não batia com obra nenhuma do ERP não
# gerava cópia e não deixava rastro: era impossível descobrir por que o grupo
# não recebeu. Guarda os 40 mais recentes; nada vai para Enviadas, que não é
# lugar de "não era para mandar".
SEM_OBRA = "comprovantes.sem_obra"


def _anotar_sem_obra(conn, centros: list[str], sp: str) -> None:
    import json
    try:
        lista = json.loads(core.ler_parametro(conn, SEM_OBRA, "") or "[]")
    except ValueError:
        lista = []
    chave = " | ".join(_limpo(c) for c in centros if _limpo(c))[:200]
    if not chave:
        return
    agora = core._agora().isoformat()
    achado = next((x for x in lista if x.get("centro") == chave), None)
    if achado:
        achado.update(vezes=int(achado.get("vezes") or 0) + 1, ultima=agora, sp=sp)
        lista.remove(achado)
        lista.insert(0, achado)
    else:
        lista.insert(0, {"centro": chave, "vezes": 1, "ultima": agora, "sp": sp})
    core.gravar_parametro(conn, SEM_OBRA, json.dumps(lista[:40], ensure_ascii=False), "o próprio sistema")


def centros_sem_obra(conn) -> list[dict]:
    import json
    try:
        return json.loads(core.ler_parametro(conn, SEM_OBRA, "") or "[]")
    except ValueError:
        return []


def _encaminhar_agora(*, sp: str, centros: list[str], mensagem: str, arquivo_url: str = "",
                      nome_arquivo: str = "", comprovante: str = "") -> dict:
    resumo = {"obras": [], "enviadas": 0, "puladas": 0, "falhas": 0}
    try:
        if not db.disponivel():
            return resumo
        sp = str(sp or "").strip()
        # A trava de repetição é por COMPROVANTE dentro da SP: a mesma SP paga
        # em duas parcelas manda as duas cópias; o mesmo PDF processado de
        # novo não manda duas vezes.
        chave = f"{sp}#{comprovante[:16]}" if comprovante else sp
        with db.conexao() as conn:
            if not instalado(conn):
                return resumo
            resumo["obras"] = obras_dos_centros(conn, centros)
            if not resumo["obras"]:
                _anotar_sem_obra(conn, centros, sp)
                return resumo
            destinos = destinos_das_obras(conn, resumo["obras"])
            ja = {r["destino_id"] for r in db.todos(
                conn, "SELECT destino_id FROM mensageria.comprovante_copias WHERE sp = :s", s=chave)}
            decisao = core.decidir(conn, TIPO)
        nome_arquivo = nome_arquivo or f"Comprovante de Pagamento - SP {sp}.pdf"
        for d in destinos:
            if d["id"] in ja:
                resumo["puladas"] += 1
                continue
            try:
                status, detalhe = _enviar_um(d, decisao, mensagem, arquivo_url, nome_arquivo)
            except Exception as e:  # noqa: BLE001 — um destinatário não derruba os outros
                logger.exception("Mensagens: falha ao copiar a SP %s para %s", sp, d.get("nome"))
                status, detalhe = "FALHOU", f"erro ao enviar: {str(e)[:200]}"
                _registrar("whatsapp" if d["canal"] == "WHATSAPP" else "telegram", d.get("destino") or "",
                           mensagem, nome_arquivo if arquivo_url else "", status, detalhe)
            with db.conexao() as conn:
                db.executar(conn, """INSERT INTO mensageria.comprovante_copias (sp, destino_id, status, detalhe)
                                     VALUES (:s, :d, :st, :de) ON CONFLICT DO NOTHING""",
                            s=chave, d=d["id"], st=status, de=(detalhe or "")[:300])
            resumo["enviadas" if status == "ENVIADO" else "falhas"] += 1
    except Exception:  # noqa: BLE001
        logger.exception("Mensagens: falha ao encaminhar o comprovante da SP %s", sp)
    return resumo


def _registrar(canal, destinatario, mensagem, nome_arquivo, status, detalhe, cpf=""):
    try:
        with db.conexao() as conn:
            core.registrar(conn, tipo=TIPO, canal=canal, destinatario=str(destinatario or "")[:40], cpf=cpf,
                           texto=mensagem, nome_arquivo=nome_arquivo, status=status, detalhe=detalhe,
                           origem="encaminhamento de comprovante")
    except Exception:  # noqa: BLE001
        logger.warning("Mensagens: não registrei a cópia do comprovante", exc_info=True)


def _enviar_um(d: dict, decisao, mensagem: str, arquivo_url: str, nome_arquivo: str) -> tuple[str, str]:
    from app.apps import notificador as n
    canal = "telegram" if d["canal"] == "TELEGRAM" else "whatsapp"
    destino = d.get("destino") or ""
    arq = nome_arquivo if arquivo_url else ""

    if canal not in decisao.canais:
        motivo = decisao.motivo or ("o tipo “Cópia de comprovante para a obra” não deixa sair por "
                                    + ("Telegram" if canal == "telegram" else "WhatsApp"))
        _registrar(canal, destino, mensagem, arq, "DESLIGADO", motivo)
        return "DESLIGADO", motivo

    if d["tipo"] in ("COLABORADOR", "PESSOA"):
        with db.conexao() as conn:
            telefone = d.get("colab_telefone") if d["tipo"] == "COLABORADOR" else destino
            bloqueio = tc.motivo_do_bloqueio(conn, telefone=telefone)
        if bloqueio:
            _registrar(canal, destino, mensagem, arq, "BARRADO", bloqueio)
            return "BARRADO", bloqueio

    if not destino:
        motivo = (f"{d['nome']} não tem Telegram ligado" if canal == "telegram"
                  else f"{d['nome']} está sem telefone completo no cadastro")
        _registrar(canal, "", mensagem, arq, "SEM_DESTINO", motivo)
        return "SEM_DESTINO", motivo

    if canal == "telegram":
        r = n._tg_notificar(chat_id=destino, mensagem=mensagem, arquivo_url=arquivo_url or None,
                            nome_arquivo=arq or None, tipo="documento" if arquivo_url else None)
        status = "ENVIADO" if r.get("ok") else "FALHOU"
        _registrar(canal, destino, mensagem, arq, status, str(r.get("detalhe") or r.get("erro") or ""))
        return status, str(r.get("detalhe") or "")

    with db.conexao() as conn:
        cabe, motivo = core.cabe_no_teto(conn)
    if not cabe:
        _registrar(canal, destino, mensagem, arq, "LIMITE", motivo)
        try:
            n._avisar_admins_do_teto(n._mensageria(), motivo, TIPO)
        except Exception:  # noqa: BLE001
            pass
        return "LIMITE", motivo
    if arquivo_url:
        r = n._wa_enviar_arquivo(destino, "documento", arquivo_url=arquivo_url,
                                 nome_arquivo=arq, legenda=mensagem)
    else:
        r = n._wa_enviar_texto(destino, mensagem)
    status = "ENVIADO" if r.get("ok") else "FALHOU"
    _registrar(canal, destino, mensagem, arq, status, str(r.get("detalhe") or r.get("erro") or ""))
    return status, str(r.get("detalhe") or "")


def testar(ident: int, por: str = "") -> Optional[dict]:
    """Uma mensagem de teste para UM destinatário, pelo mesmo caminho da
    cópia (mesma decisão do tipo, mesmo teto, mesmo registro). None se o
    destinatário não existe."""
    with db.conexao() as conn:
        d = next((x for x in listar(conn) if x["id"] == int(ident)), None)
        if not d:
            return None
        decisao = core.decidir(conn, TIPO)
    texto = (f"✅ Teste do encaminhamento de comprovantes da BWS, pedido por {por or 'um administrador'}.\n\n"
             "A partir de agora os comprovantes de pagamento das obras escolhidas chegam por aqui.")
    status, detalhe = _enviar_um(d, decisao, texto, "", "")
    return {"status": status, "detalhe": detalhe, "destino": d.get("destino") or ""}


# ---------------------------------------------------------------------------
# OS GRUPOS DO NÚMERO DA BWS (02/12/2026)
#
# Ele: *"eu preciso descobrir o ID de um grupo que eu vou adicionar agora.
# (…) antigamente eu utilizava um webhook do make.com (…) ou tem outra forma
# de eu descobrir o ID do grupo?"* O robô do WhatsApp IGNORA mensagem de grupo
# (de propósito: não responde no grupo), então o ID não aparece em lugar
# nenhum. Aqui se pergunta ao Z-API quais conversas o número tem, e ficam só
# os grupos. UMA ida ao Z-API por clique no botão; nada fica guardado.
# ---------------------------------------------------------------------------
def grupos_do_whatsapp() -> list[dict]:
    import requests
    from app.apps import notificador as n
    if not n.whatsapp_configurado():
        raise ValueError("o WhatsApp (Z-API) não está configurado neste servidor")
    cab = {"Client-Token": n._wa_credenciais()["client_token"]} if n._wa_credenciais()["client_token"] else {}
    grupos, vistos = [], set()
    for pagina in range(1, 6):                    # até 5 páginas de 200 conversas
        try:
            r = requests.get(n._wa_url("chats"), params={"page": pagina, "pageSize": 200},
                             headers=cab, timeout=30)
        except requests.RequestException as e:
            raise ValueError(f"não consegui falar com o Z-API: {str(e)[:120]}")
        if r.status_code != 200:
            raise ValueError(f"o Z-API respondeu {r.status_code}: {r.text[:160]}")
        itens = r.json() if r.content else []
        if isinstance(itens, dict):
            itens = itens.get("chats") or itens.get("data") or []
        for c in itens or []:
            ident = str(c.get("phone") or c.get("id") or "")
            if not (c.get("isGroup") or ident.endswith("-group") or ident.endswith("@g.us")):
                continue
            try:
                ident = normalizar_grupo(ident)
            except ValueError:
                continue
            if ident not in vistos:
                vistos.add(ident)
                grupos.append({"id": ident, "nome": str(c.get("name") or "").strip() or "(grupo sem nome)"})
        if len(itens or []) < 200:
            break
    return sorted(grupos, key=lambda g: g["nome"].lower())


# ---------------------------------------------------------------------------
# "ENVIAR AO GRUPO" A PARTIR DO REGISTRO PAGO (02/12/2026)
#
# Ele: *"a partir de análise SP, de dentro do registro pago, eu conseguisse
# enviar a informação de pagamento ao grupo, com aquela mensagem padrão e o
# comprovante."* O BOTÃO é do Análise de SPs (a tela é dele); o ENVIO é daqui —
# a mesma decisão de quem recebe, o mesmo teto, o mesmo registro. O Análise de
# SPs chama estas duas funções e não reimplementa nada.
# ---------------------------------------------------------------------------
def quem_recebe(centros: list[str]) -> list[dict]:
    """Os destinatários ativos das obras destes centros de custo — para a tela
    só mostrar o botão quando há para quem mandar. [] se a migração 135 não
    estiver aplicada ou o banco não responder (o botão simplesmente some)."""
    try:
        if not db.disponivel():
            return []
        with db.conexao() as conn:
            if not instalado(conn):
                return []
            return [{"id": d["id"], "nome": d["nome"], "tipo": d["tipo"], "canal": d["canal"]}
                    for d in destinos_das_obras(conn, obras_dos_centros(conn, centros))]
    except Exception:  # noqa: BLE001
        logger.warning("Mensagens: não consegui saber quem recebe a cópia", exc_info=True)
        return []


def enviar_agora(*, sp: str, centros: list[str], mensagem: str, arquivo_url: str = "",
                 nome_arquivo: str = "", por: str = "") -> dict:
    """Manda AGORA (sem segundo plano) a mensagem e o comprovante para quem
    acompanha as obras da SP — inclusive para quem já recebeu: é o "mandar de
    novo" de quem clicou. Devolve, por destinatário, o que aconteceu:
        {"obras": [ids], "destinos": [{"nome", "status", "detalhe"}]}
    status: ENVIADO | FALHOU | SEM_DESTINO | LIMITE | DESLIGADO | BARRADO."""
    sp = str(sp or "").strip()
    if not sp:
        raise ValueError("informe o número da SP")
    if not db.disponivel():
        raise ValueError("a Mensageria não está disponível no banco agora")
    with db.conexao() as conn:
        if not instalado(conn):
            raise ValueError("o encaminhamento de comprovantes ainda não está instalado (atualização 135)")
        obras = obras_dos_centros(conn, centros)
        destinos = destinos_das_obras(conn, obras)
        decisao = core.decidir(conn, TIPO)
    if not destinos:
        return {"obras": obras, "destinos": []}
    nome_arquivo = nome_arquivo or f"Comprovante de Pagamento - SP {sp}.pdf"
    saida = []
    for d in destinos:
        status, detalhe = _enviar_um(d, decisao, mensagem, arquivo_url, nome_arquivo)
        with db.conexao() as conn:
            db.executar(conn, """INSERT INTO mensageria.comprovante_copias (sp, destino_id, status, detalhe)
                                 VALUES (:s, :d, :st, :de)
                                 ON CONFLICT (sp, destino_id) DO UPDATE
                                    SET status = EXCLUDED.status, detalhe = EXCLUDED.detalhe, criado_em = now()""",
                        s=sp, d=d["id"], st=status, de=(f"reenviado por {por}: " if por else "") + (detalhe or "")[:250])
        saida.append({"nome": d["nome"], "status": status, "detalhe": detalhe})
    logger.info("Mensagens: comprovante da SP %s enviado à mão por %s para %d destinatário(s)",
                sp, por, len(saida))
    return {"obras": obras, "destinos": saida}
