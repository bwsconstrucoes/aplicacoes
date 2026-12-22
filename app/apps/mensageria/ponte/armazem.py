# -*- coding: utf-8 -*-
"""
O banco da ponte: os números e as mensagens (migração 147, schema `mensageria`).

Tudo aqui recebe uma conexão aberta (`db.conexao()`), como o resto da
mensageria, para a tela e a ponte poderem juntar operações numa transação só.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import re
import secrets
from typing import Optional

from sqlalchemy.engine import Connection

from .. import db

SITUACOES = ("NOVO", "AGUARDANDO_QR", "CONECTADO", "DESCONECTADO", "SAIU", "BANIDO", "ERRO")
TIPOS_MSG = ("texto", "imagem", "documento", "audio", "video", "figurinha", "outro")

_CAMPOS = """id, apelido, area, instancia, telefone, sessao_jid, nome_no_whatsapp, ligado, guardar_mensagens,
             situacao, detalhe, webhook_recebidas, criado_em, criado_por, conectado_em,
             ultima_mensagem_em"""


def instalado(conn: Connection) -> bool:
    return db.um(conn, """SELECT 1 AS x FROM information_schema.tables
                           WHERE table_schema = 'mensageria' AND table_name = 'ponte_numeros'""") is not None


def resumo_do_token(token: str) -> str:
    return hashlib.sha256((token or "").encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# Números
# ---------------------------------------------------------------------------
def _area(area) -> str:
    return re.sub(r"\s+", " ", str(area or "").strip())[:40]


def criar_numero(conn: Connection, apelido: str, quem: str = "", area: str = "") -> tuple[dict, str]:
    """Cadastra um número novo (ainda sem parear). Devolve o número e o TOKEN,
    que só existe neste momento: o banco guarda apenas o resumo dele."""
    apelido = re.sub(r"\s+", " ", (apelido or "").strip())[:60]
    if not apelido:
        raise ValueError("dê um nome ao número (ex.: BWS, Marcelo pessoal)")
    if db.um(conn, "SELECT 1 AS x FROM mensageria.ponte_numeros WHERE lower(apelido) = lower(:a)", a=apelido):
        raise ValueError(f"já existe um número chamado “{apelido}”")
    instancia = secrets.token_hex(8).upper()
    token = secrets.token_hex(16).upper()
    linha = db.um(conn, f"""INSERT INTO mensageria.ponte_numeros (apelido, area, instancia, token_resumo, criado_por)
                            VALUES (:a, :ar, :i, :t, :q) RETURNING {_CAMPOS}""",
                  a=apelido, ar=_area(area), i=instancia, t=resumo_do_token(token), q=(quem or "")[:80])
    return linha, token


def trocar_token(conn: Connection, numero_id: int) -> str:
    token = secrets.token_hex(16).upper()
    if not db.executar(conn, "UPDATE mensageria.ponte_numeros SET token_resumo = :t WHERE id = :id",
                       t=resumo_do_token(token), id=numero_id):
        raise ValueError("número não encontrado")
    return token


def listar_numeros(conn: Connection) -> list[dict]:
    return db.todos(conn, f"SELECT {_CAMPOS} FROM mensageria.ponte_numeros ORDER BY id")


def numero(conn: Connection, numero_id: int) -> Optional[dict]:
    return db.um(conn, f"SELECT {_CAMPOS} FROM mensageria.ponte_numeros WHERE id = :id", id=numero_id)


def numero_pela_instancia(conn: Connection, instancia: str, token: str) -> Optional[dict]:
    """O número dono deste endereço, SE o token confere. Token errado e
    instância inexistente respondem igual (None): não se confirma que existe."""
    linha = db.um(conn, f"SELECT {_CAMPOS}, token_resumo FROM mensageria.ponte_numeros WHERE instancia = :i",
                  i=(instancia or "").strip().upper()[:40])
    if not linha:
        return None
    if not hmac.compare_digest(linha.pop("token_resumo"), resumo_do_token((token or "").strip().upper())):
        return None
    return linha


def numeros_ligados(conn: Connection) -> list[dict]:
    return db.todos(conn, f"SELECT {_CAMPOS} FROM mensageria.ponte_numeros WHERE ligado ORDER BY id")


def alterar(conn: Connection, numero_id: int, **campos) -> None:
    """Muda o que a tela deixa mudar: apelido, área, ligado, guardar_mensagens, webhook_recebidas."""
    permitidos = {"apelido", "area", "ligado", "guardar_mensagens", "webhook_recebidas"}
    campos = {k: v for k, v in campos.items() if k in permitidos and v is not None}
    if "apelido" in campos:
        campos["apelido"] = re.sub(r"\s+", " ", str(campos["apelido"]).strip())[:60]
        if not campos["apelido"]:
            raise ValueError("o nome do número não pode ficar vazio")
    if "area" in campos:
        campos["area"] = _area(campos["area"])
    if "webhook_recebidas" in campos:
        w = str(campos["webhook_recebidas"]).strip()[:500]
        if w and not w.startswith("https://"):
            raise ValueError("o endereço de repasse precisa começar com https://")
        campos["webhook_recebidas"] = w
    if not campos:
        return
    sets = ", ".join(f"{k} = :{k}" for k in campos)
    if not db.executar(conn, f"UPDATE mensageria.ponte_numeros SET {sets} WHERE id = :id", id=numero_id, **campos):
        raise ValueError("número não encontrado")


def anotar_situacao(conn: Connection, numero_id: int, situacao: str, detalhe: str = "",
                    telefone: str | None = None, nome: str | None = None,
                    sessao_jid: str | None = None) -> None:
    """`sessao_jid=""` apaga o pareamento (o número saiu: só volta com QR Code)."""
    if situacao not in SITUACOES:
        raise ValueError(f"situação desconhecida: {situacao}")
    db.executar(conn, """UPDATE mensageria.ponte_numeros
                            SET situacao = :s, detalhe = :d,
                                telefone = COALESCE(:tel, telefone),
                                nome_no_whatsapp = COALESCE(:nome, nome_no_whatsapp),
                                sessao_jid = COALESCE(:jid, sessao_jid),
                                conectado_em = CASE WHEN :s = 'CONECTADO' THEN now() ELSE conectado_em END
                          WHERE id = :id""",
                s=situacao, d=(detalhe or "")[:400], tel=telefone, nome=nome, jid=sessao_jid, id=numero_id)


def apagar_numero(conn: Connection, numero_id: int) -> None:
    if not db.executar(conn, "DELETE FROM mensageria.ponte_numeros WHERE id = :id", id=numero_id):
        raise ValueError("número não encontrado")


# ---------------------------------------------------------------------------
# Mensagens
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# O PRAZO DAS MENSAGENS GUARDADAS (22/12/2026)
#
# O dono, com quase 5.000 guardadas: *"devia ter um botão para limpar, não? Ou
# tem um prazo (…) ou elas ficam eternamente aqui?"* Ficavam. Decisão dele:
# *"90 dias é um bom prazo, e coloco um botão também para zerar."*
#
# ⚠️ A ARMADILHA, e é por ela que o prazo não é só um DELETE: a mensagem guardada
# é também a MEMÓRIA de "já vi esta" — `guardar_mensagem` devolve se era nova,
# e só a nova vai ao carteiro (robôs, Baixa, Apps Script) e ao repasse. O
# WhatsApp reenvia mensagens ao reconectar. Apagada a memória, a reenviada
# pareceria nova e um comando antigo ("agendar 123") iria ao robô de novo.
# Por isso há um CORTE: mensagem mais velha que o prazo, ou que o "zerar" do
# número, não é guardada nem levada a lugar nenhum.
# ---------------------------------------------------------------------------
RETENCAO_DIAS = 90
_zerado_em: dict[int, Optional[dt.datetime]] = {}
_ultima_faxina = 0.0


def _aware(momento) -> dt.datetime:
    if not isinstance(momento, dt.datetime):
        return dt.datetime.now(dt.timezone.utc)
    return momento if momento.tzinfo else momento.replace(tzinfo=dt.timezone.utc)


def _chave_zerado(numero_id: int) -> str:
    return f"ponte.zerado_em.{int(numero_id)}"


def zerado_em(conn: Connection, numero_id: int) -> Optional[dt.datetime]:
    if numero_id not in _zerado_em:
        from .. import core
        bruto = core.ler_parametro(conn, _chave_zerado(numero_id), "")
        try:
            _zerado_em[numero_id] = _aware(dt.datetime.fromisoformat(bruto)) if bruto else None
        except ValueError:
            _zerado_em[numero_id] = None
    return _zerado_em[numero_id]


def corte(conn: Connection, numero_id: int, agora: Optional[dt.datetime] = None) -> dt.datetime:
    """Mensagem com hora ANTES disto é velha: não se guarda nem se leva."""
    agora = _aware(agora or dt.datetime.now(dt.timezone.utc))
    limite = agora - dt.timedelta(days=RETENCAO_DIAS)
    z = zerado_em(conn, numero_id)
    return max(limite, z) if z else limite


def faxina(conn: Connection) -> int:
    """Apaga as mensagens com mais de 90 dias, de todos os números."""
    return db.executar(conn, "DELETE FROM mensageria.ponte_mensagens WHERE momento < now() - make_interval(days => :d)",
                       d=RETENCAO_DIAS)


def _faxina_se_preciso(conn: Connection) -> None:
    """Uma faxina por dia, feita pela primeira mensagem que passar (o serviço
    não tem relógio)."""
    global _ultima_faxina
    import time as _t
    if _t.time() - _ultima_faxina < 24 * 3600:
        return
    _ultima_faxina = _t.time()
    try:
        n = faxina(conn)
        if n:
            import logging as _l
            _l.getLogger("mensageria.ponte").info("Ponte: faxina apagou %d mensagem(ns) com mais de %d dias",
                                                  n, RETENCAO_DIAS)
    except Exception:  # noqa: BLE001 — faxina que falha não pode derrubar a mensagem que chegou
        import logging as _l
        _l.getLogger("mensageria.ponte").warning("Ponte: a faxina das mensagens falhou", exc_info=True)


def zerar_mensagens(conn: Connection, numero_id: int, quem: str = "") -> int:
    """O botão "apagar as mensagens guardadas" de um número. Marca a hora do
    zerar — o que chegar depois com hora anterior a ela é reenvio, e é ignorado."""
    from .. import core
    agora = dt.datetime.now(dt.timezone.utc)
    n = db.executar(conn, "DELETE FROM mensageria.ponte_mensagens WHERE numero_id = :n", n=int(numero_id))
    core.gravar_parametro(conn, _chave_zerado(numero_id), agora.isoformat(), quem or "")
    _zerado_em[int(numero_id)] = agora
    return n


def guardar_mensagem(conn: Connection, numero_id: int, m: dict) -> bool:
    """Guarda uma mensagem (recebida ou enviada). A mesma mensagem duas vezes
    (o WhatsApp reenvia ao reconectar) é ignorada. Devolve se era nova.
    Mensagem mais velha que o corte (prazo ou "zerar") também volta como NÃO
    nova — ver o comentário do prazo, acima."""
    momento = _aware(m.get("momento") or dt.datetime.now(dt.timezone.utc))
    if momento < corte(conn, numero_id):
        return False
    _faxina_se_preciso(conn)
    tipo = m.get("tipo") if m.get("tipo") in TIPOS_MSG else "outro"
    novas = db.executar(conn, """
        INSERT INTO mensageria.ponte_mensagens
               (numero_id, mensagem_id, conversa, eh_grupo, remetente, remetente_nome, de_mim,
                tipo, texto, nome_arquivo, momento)
        VALUES (:n, :mid, :conv, :g, :rem, :rnome, :mim, :tipo, :texto, :arq, :momento)
        ON CONFLICT (numero_id, mensagem_id) DO NOTHING""",
        n=numero_id, mid=str(m.get("mensagem_id") or "")[:120], conv=str(m.get("conversa") or "")[:80],
        g=bool(m.get("eh_grupo")), rem=str(m.get("remetente") or "")[:80],
        rnome=str(m.get("remetente_nome") or "")[:120], mim=bool(m.get("de_mim")), tipo=tipo,
        texto=str(m.get("texto") or "")[:20000], arq=str(m.get("nome_arquivo") or "")[:255], momento=momento)
    if novas:
        db.executar(conn, """UPDATE mensageria.ponte_numeros
                                SET ultima_mensagem_em = GREATEST(COALESCE(ultima_mensagem_em, :m), :m)
                              WHERE id = :id""", m=momento, id=numero_id)
    return bool(novas)


def contar_mensagens(conn: Connection) -> dict[int, int]:
    return {l["numero_id"]: l["n"] for l in db.todos(
        conn, "SELECT numero_id, count(*) AS n FROM mensageria.ponte_mensagens GROUP BY numero_id")}


def conversas(conn: Connection, numero_id: int, limite: int = 200) -> list[dict]:
    """As conversas com mensagem guardada, da mais recente para a mais antiga."""
    return db.todos(conn, """
        SELECT conversa, bool_or(eh_grupo) AS eh_grupo, max(momento) AS ultima, count(*) AS mensagens,
               (array_agg(remetente_nome ORDER BY momento DESC) FILTER (WHERE NOT de_mim AND remetente_nome <> ''))[1]
                   AS ultimo_nome
          FROM mensageria.ponte_mensagens WHERE numero_id = :n
         GROUP BY conversa ORDER BY ultima DESC LIMIT :lim""", n=numero_id, lim=max(1, min(limite, 1000)))


def areas(conn: Connection) -> list[str]:
    """As áreas já usadas, para a tela sugerir (e não nascer "Financeiro" e "financeiro")."""
    return [l["area"] for l in db.todos(conn, """SELECT DISTINCT area FROM mensageria.ponte_numeros
                                                  WHERE area <> '' ORDER BY area""")]


def mensagens(conn: Connection, numero_id: int, conversa: str = "", busca: str = "",
              limite: int = 200) -> list[dict]:
    """As mensagens de um número, da mais nova para a mais velha. Com `conversa`,
    só as dela; com `busca`, só as que têm o trecho no texto, no nome de quem
    mandou ou no nome do arquivo (sem diferenciar maiúscula nem acento)."""
    filtros, params = ["numero_id = :n"], {"n": numero_id, "lim": max(1, min(int(limite or 200), 1000))}
    if conversa:
        filtros.append("conversa = :c")
        params["c"] = str(conversa)[:80]
    if busca and busca.strip():
        filtros.append("""(texto ILIKE :b OR remetente_nome ILIKE :b OR nome_arquivo ILIKE :b
                           OR remetente ILIKE :b OR conversa ILIKE :b)""")
        params["b"] = "%" + busca.strip()[:80].replace("%", r"\%").replace("_", r"\_") + "%"
    return db.todos(conn, f"""
        SELECT id, mensagem_id, conversa, eh_grupo, remetente, remetente_nome, de_mim, tipo, texto,
               nome_arquivo, momento
          FROM mensageria.ponte_mensagens
         WHERE {" AND ".join(filtros)}
         ORDER BY momento DESC, id DESC LIMIT :lim""", **params)


# ---------------------------------------------------------------------------
# Carteiros (migração 152): grupo → endereço do Apps Script
# ---------------------------------------------------------------------------
_CAMPOS_CARTEIRO = """id, numero_id, grupo, grupo_nome, url, token, citar, ativo, criado_em, criado_por,
                      ultimo_envio_em, ultimo_resultado"""


def _url_https(url) -> str:
    url = str(url or "").strip()
    if url in ("interno://baixabradesco", "interno://robobradesco"):   # carteiro.DESTINOS_INTERNOS
        return url
    if url.startswith("dropbox:"):                                       # robo_pasta.PREFIXO
        from .robo_pasta import destino
        return destino(url)
    if not re.match(r"^https://[^\s/]+\.[^\s]+$", url):
        raise ValueError("o endereço precisa começar com https://")
    return url[:500]


def carteiros(conn: Connection, numero_id: int | None = None) -> list[dict]:
    filtro = "WHERE numero_id = :n" if numero_id is not None else ""
    return db.todos(conn, f"SELECT {_CAMPOS_CARTEIRO} FROM mensageria.ponte_carteiros {filtro} ORDER BY id",
                    n=numero_id)


def criar_carteiro(conn: Connection, numero_id: int, grupo: str, grupo_nome: str, url: str,
                   quem: str = "") -> dict:
    grupo = str(grupo or "").strip()
    if not grupo.endswith("-group"):
        raise ValueError("escolha um grupo")
    if db.um(conn, "SELECT 1 AS x FROM mensageria.ponte_carteiros WHERE numero_id = :n AND grupo = :g",
             n=numero_id, g=grupo):
        raise ValueError("este grupo já tem carteiro neste número")
    return db.um(conn, f"""
        INSERT INTO mensageria.ponte_carteiros (numero_id, grupo, grupo_nome, url, token, criado_por)
        VALUES (:n, :g, :gn, :u, :t, :q) RETURNING {_CAMPOS_CARTEIRO}""",
        n=numero_id, g=grupo[:80], gn=str(grupo_nome or "")[:200], u=_url_https(url),
        t=secrets.token_urlsafe(24), q=str(quem or "")[:120])


def alterar_carteiro(conn: Connection, carteiro_id: int, **campos) -> None:
    sets, params = [], {"id": carteiro_id}
    if campos.get("url") is not None:
        sets.append("url = :u"); params["u"] = _url_https(campos["url"])
    for chave in ("citar", "ativo"):
        if campos.get(chave) is not None:
            sets.append(f"{chave} = :{chave}"); params[chave] = bool(campos[chave])
    if campos.get("novo_token"):
        sets.append("token = :t"); params["t"] = secrets.token_urlsafe(24)
    if sets:
        db.executar(conn, f"UPDATE mensageria.ponte_carteiros SET {', '.join(sets)} WHERE id = :id", **params)


def apagar_carteiro(conn: Connection, carteiro_id: int) -> None:
    db.executar(conn, "DELETE FROM mensageria.ponte_carteiros WHERE id = :id", id=carteiro_id)


def anotar_carteiro(conn: Connection, carteiro_id: int, resultado: str) -> None:
    db.executar(conn, """UPDATE mensageria.ponte_carteiros
                            SET ultimo_envio_em = now(), ultimo_resultado = :r WHERE id = :id""",
                r=str(resultado or "")[:300], id=carteiro_id)
