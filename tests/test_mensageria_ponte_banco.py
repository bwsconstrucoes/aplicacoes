# -*- coding: utf-8 -*-
"""A ponte do WhatsApp com banco de verdade: a migração 147 e o armazém
(senha guardada só em resumo, mensagem repetida ignorada, conversas)."""
from __future__ import annotations

import datetime as dt

import pytest
from sqlalchemy import text

from app.apps.mensageria.ponte import armazem

pytestmark = pytest.mark.banco


@pytest.fixture
def conn(banco):
    with banco.connect() as c:
        trans = c.begin()
        c.execute(text("DELETE FROM mensageria.ponte_numeros"))
        yield c
        trans.rollback()


def test_a_migracao_147_criou_as_tabelas_e_o_schema_das_sessoes(conn):
    tabelas = {r[0] for r in conn.execute(text(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'mensageria'"))}
    assert {"ponte_numeros", "ponte_mensagens"} <= tabelas
    assert conn.execute(text("SELECT 1 FROM information_schema.schemata WHERE schema_name = 'ponte_sessoes'")).first()
    assert armazem.instalado(conn)


def test_o_token_so_existe_na_criacao_e_confere_pelo_resumo(conn):
    numero, token = armazem.criar_numero(conn, "  Marcelo   pessoal ", "Marcelo")
    assert numero["apelido"] == "Marcelo pessoal" and numero["situacao"] == "NOVO" and numero["ligado"]
    guardado = conn.execute(text("SELECT token_resumo FROM mensageria.ponte_numeros WHERE id = :i"),
                            {"i": numero["id"]}).scalar()
    assert token not in guardado and guardado == armazem.resumo_do_token(token)
    assert armazem.numero_pela_instancia(conn, numero["instancia"], token)["id"] == numero["id"]
    assert armazem.numero_pela_instancia(conn, numero["instancia"].lower(), token.lower())["id"] == numero["id"]
    assert armazem.numero_pela_instancia(conn, numero["instancia"], "ERRADO") is None
    assert armazem.numero_pela_instancia(conn, "NAOEXISTE", token) is None
    novo = armazem.trocar_token(conn, numero["id"])
    assert armazem.numero_pela_instancia(conn, numero["instancia"], token) is None
    assert armazem.numero_pela_instancia(conn, numero["instancia"], novo) is not None


def test_nome_repetido_e_recusado(conn):
    armazem.criar_numero(conn, "BWS")
    with pytest.raises(ValueError, match="já existe"):
        armazem.criar_numero(conn, "bws")
    with pytest.raises(ValueError):
        armazem.criar_numero(conn, "   ")


def test_situacao_guarda_e_apaga_o_pareamento(conn):
    n, _ = armazem.criar_numero(conn, "BWS")
    armazem.anotar_situacao(conn, n["id"], "CONECTADO", telefone="5585999990000", nome="BWS",
                            sessao_jid="5585999990000:3@s.whatsapp.net")
    linha = armazem.numero(conn, n["id"])
    assert linha["situacao"] == "CONECTADO" and linha["conectado_em"] is not None
    assert linha["sessao_jid"] == "5585999990000:3@s.whatsapp.net" and linha["telefone"] == "5585999990000"
    armazem.anotar_situacao(conn, n["id"], "DESCONECTADO", "caiu")           # sem jid: mantém o pareamento
    assert armazem.numero(conn, n["id"])["sessao_jid"] != ""
    armazem.anotar_situacao(conn, n["id"], "SAIU", "saiu", sessao_jid="")
    assert armazem.numero(conn, n["id"])["sessao_jid"] == ""
    with pytest.raises(ValueError):
        armazem.anotar_situacao(conn, n["id"], "VOANDO")


def test_mensagem_repetida_e_ignorada_e_conversas_saem_da_mais_recente(conn):
    n, _ = armazem.criar_numero(conn, "BWS")
    agora = dt.datetime.now(dt.timezone.utc)
    m = {"mensagem_id": "A", "conversa": "5585999990000", "remetente_nome": "Fulano", "tipo": "texto",
         "texto": "oi", "momento": agora - dt.timedelta(hours=2)}
    assert armazem.guardar_mensagem(conn, n["id"], m) is True
    assert armazem.guardar_mensagem(conn, n["id"], m) is False                # o WhatsApp reenviou
    armazem.guardar_mensagem(conn, n["id"], {"mensagem_id": "B", "conversa": "1203-group", "eh_grupo": True,
                                             "tipo": "documento", "nome_arquivo": "nf.pdf", "momento": agora})
    armazem.guardar_mensagem(conn, n["id"], {"mensagem_id": "C", "conversa": "1203-group", "tipo": "estranho",
                                             "momento": agora - dt.timedelta(minutes=1)})
    assert armazem.contar_mensagens(conn) == {n["id"]: 3}
    conv = armazem.conversas(conn, n["id"])
    assert [c["conversa"] for c in conv] == ["1203-group", "5585999990000"]
    assert conv[0]["eh_grupo"] is True and conv[0]["mensagens"] == 2 and conv[1]["ultimo_nome"] == "Fulano"
    assert armazem.numero(conn, n["id"])["ultima_mensagem_em"] == agora
    tipo = conn.execute(text("SELECT tipo FROM mensageria.ponte_mensagens WHERE mensagem_id = 'C'")).scalar()
    assert tipo == "outro"


def test_alterar_valida_o_repasse_e_apagar_leva_as_mensagens(conn):
    n, _ = armazem.criar_numero(conn, "BWS")
    with pytest.raises(ValueError, match="https"):
        armazem.alterar(conn, n["id"], webhook_recebidas="http://inseguro")
    armazem.alterar(conn, n["id"], ligado=False, guardar_mensagens=False,
                    webhook_recebidas="https://x/api/chatbot/webhook?secret=s")
    linha = armazem.numero(conn, n["id"])
    assert (linha["ligado"], linha["guardar_mensagens"]) == (False, False)
    assert armazem.numeros_ligados(conn) == []
    armazem.guardar_mensagem(conn, n["id"], {"mensagem_id": "A", "texto": "oi", "tipo": "texto"})
    armazem.apagar_numero(conn, n["id"])
    assert conn.execute(text("SELECT count(*) FROM mensageria.ponte_mensagens")).scalar() == 0
    with pytest.raises(ValueError):
        armazem.apagar_numero(conn, n["id"])


def test_area_do_numero_e_ver_as_mensagens_de_um_numero_so(conn):
    fin, _ = armazem.criar_numero(conn, "Financeiro", area="  Financeiro ")
    sup, _ = armazem.criar_numero(conn, "Suprimentos", area="Suprimentos")
    assert armazem.numero(conn, fin["id"])["area"] == "Financeiro"
    armazem.alterar(conn, sup["id"], area="Compras")
    assert armazem.areas(conn) == ["Compras", "Financeiro"]
    agora = dt.datetime.now(dt.timezone.utc)
    for i, (n, conv, txt, nome) in enumerate([
            (fin, "5585999990000", "boleto da JOÃO materiais", "Fulano"),
            (fin, "1203-group", "comprovante pago", "Beltrano"),
            (fin, "1203-group", "100% conferido", "Beltrano"),
            (sup, "5585911112222", "boleto do cimento", "Sicrano")]):
        armazem.guardar_mensagem(conn, n["id"], {"mensagem_id": f"M{i}", "conversa": conv, "texto": txt,
                                                 "remetente_nome": nome, "tipo": "texto",
                                                 "momento": agora - dt.timedelta(minutes=10 - i)})
    # Um número de cada vez: o boleto do Suprimentos não aparece no Financeiro
    assert [m["mensagem_id"] for m in armazem.mensagens(conn, fin["id"])] == ["M2", "M1", "M0"]
    assert [m["mensagem_id"] for m in armazem.mensagens(conn, fin["id"], conversa="1203-group")] == ["M2", "M1"]
    assert [m["mensagem_id"] for m in armazem.mensagens(conn, fin["id"], busca="joão")] == ["M0"]   # sem caixa
    assert [m["mensagem_id"] for m in armazem.mensagens(conn, fin["id"], busca="beltrano")] == ["M2", "M1"]
    assert [m["mensagem_id"] for m in armazem.mensagens(conn, fin["id"], busca="100%")] == ["M2"]  # % é letra
    assert len(armazem.mensagens(conn, fin["id"], limite=1)) == 1


def test_carteiros_migracao_152(conn):
    n, _ = armazem.criar_numero(conn, "Pessoal")
    c = armazem.criar_carteiro(conn, n["id"], "1203-group", "Comprovantes", "https://script.google.com/macros/s/X/exec",
                               "Marcelo")
    assert c["ativo"] and c["citar"] and len(c["token"]) >= 30 and c["ultimo_resultado"] == ""
    with pytest.raises(ValueError, match="já tem carteiro"):
        armazem.criar_carteiro(conn, n["id"], "1203-group", "", "https://x.com/exec")
    with pytest.raises(ValueError, match="https"):
        armazem.criar_carteiro(conn, n["id"], "999-group", "", "http://x.com/exec")
    with pytest.raises(ValueError, match="grupo"):
        armazem.criar_carteiro(conn, n["id"], "5585999990000", "", "https://x.com/exec")
    antigo = c["token"]
    armazem.alterar_carteiro(conn, c["id"], ativo=False, citar=False, novo_token=True)
    armazem.anotar_carteiro(conn, c["id"], "texto: ok, 1 resposta(s)")
    [r] = armazem.carteiros(conn, n["id"])
    assert not r["ativo"] and not r["citar"] and r["token"] != antigo
    assert r["ultimo_resultado"].startswith("texto: ok") and r["ultimo_envio_em"] is not None
    armazem.apagar_numero(conn, n["id"])                         # apagar o número leva os carteiros junto
    assert armazem.carteiros(conn) == []


def test_destino_baixa_bradesco_e_aceito_sem_https(conn):
    n, _ = armazem.criar_numero(conn, "Pessoal")
    c = armazem.criar_carteiro(conn, n["id"], "1203-group", "Comprovantes", "interno://baixabradesco")
    assert c["url"] == "interno://baixabradesco"


# ---------------------------------------------------------------------------
# 22/12/2026 — o prazo de 90 dias e o "zerar" das mensagens guardadas, e o corte
# que impede o reenvio do WhatsApp de virar comando de novo
# ---------------------------------------------------------------------------
def _m(mid, dias_atras=0, **kw):
    import datetime as _dt
    return {"mensagem_id": mid, "conversa": "1203-group", "eh_grupo": True, "tipo": "texto", "texto": "oi",
            "momento": _dt.datetime.now(_dt.timezone.utc) - _dt.timedelta(days=dias_atras), **kw}


def test_mensagem_mais_velha_que_90_dias_nao_e_nova_nem_guardada(conn):
    n, _ = armazem.criar_numero(conn, "Teste prazo", "")
    assert armazem.guardar_mensagem(conn, n["id"], _m("A", dias_atras=1)) is True
    assert armazem.guardar_mensagem(conn, n["id"], _m("B", dias_atras=91)) is False
    assert armazem.contar_mensagens(conn).get(n["id"]) == 1


def test_a_faxina_apaga_o_que_passou_de_90_dias(conn):
    n, _ = armazem.criar_numero(conn, "Teste faxina", "")
    armazem.guardar_mensagem(conn, n["id"], _m("A", dias_atras=1))
    conn.execute(text("""INSERT INTO mensageria.ponte_mensagens (numero_id, mensagem_id, momento)
                         VALUES (:n, 'VELHA', now() - interval '100 days')"""), {"n": n["id"]})
    assert armazem.faxina(conn) >= 1
    assert armazem.contar_mensagens(conn).get(n["id"]) == 1


def test_zerar_apaga_tudo_e_o_reenvio_do_whatsapp_nao_vira_mensagem_nova(conn):
    import datetime as _dt
    n, _ = armazem.criar_numero(conn, "Teste zerar", "")
    ontem = _m("CMD", dias_atras=1, texto="agendar 123")
    assert armazem.guardar_mensagem(conn, n["id"], ontem) is True
    assert armazem.zerar_mensagens(conn, n["id"], "Marcelo") == 1
    assert armazem.contar_mensagens(conn).get(n["id"]) is None
    # o WhatsApp reconecta e reenvia a de ontem: não pode ir ao robô de novo
    assert armazem.guardar_mensagem(conn, n["id"], ontem) is False
    # a que chega depois do zerar é nova e é guardada
    assert armazem.guardar_mensagem(conn, n["id"], {**_m("NOVA"),
                                                    "momento": _dt.datetime.now(_dt.timezone.utc)
                                                    + _dt.timedelta(seconds=1)}) is True
