# -*- coding: utf-8 -*-
"""
A ANÁLISE PROFUNDA — o bloco "[PROF …]" no fim da coluna AL (31/12/2026).

O operador de IA do financeiro grava o bloco no fim da AL, depois do texto da
IA de duplicidade, separado por " | ". A ficha mostra o bloco SEMPRE (com ou
sem "COM RISCO"), e o texto de risco continua sendo só o de antes.
"""
import pytest

from app.apps.analisesps import analise_profunda as ap
from tests.test_analisesps_usuarios_banco import (  # noqa: F401 — fixtures
    SENHA_MESTRE_OPERADOR, app, banco_acesso)

RISCO = "Pagamento COM RISCO de duplicidade com a SP 1490000001"
BLOCO = ("[PROF 31/12 v1 #a1b2c3 ATENÇÃO] valor 30% acima da média do credor; "
         "pergunta ao dono: houve reajuste?; decisão: —; revisar em 15/01")


def test_separa_o_texto_de_antes_do_bloco():
    antes, blocos = ap.separar(RISCO + " | " + BLOCO)
    assert antes == RISCO
    [b] = blocos
    assert (b["data"], b["versao"], b["hash"], b["veredito"], b["classe"]) == (
        "31/12", "1", "a1b2c3", "ATENÇÃO", "atencao")
    assert b["achados"].startswith("valor 30% acima") and b["revisar"] == "15/01"


def test_sem_bloco_o_texto_volta_igual_e_bloco_sozinho_tambem_le():
    assert ap.separar(RISCO) == (RISCO, [])
    assert ap.separar("") == ("", []) and ap.separar(None) == ("", [])
    antes, [b] = ap.separar(BLOCO)
    assert antes == "" and b["veredito"] == "ATENÇÃO"


def test_dois_blocos_o_ultimo_e_o_que_vale():
    velho = "[PROF 10/12 v1 #000000 OK] tudo certo"
    antes, blocos = ap.separar(RISCO + " | " + velho + " | " + BLOCO)
    assert antes == RISCO and [b["data"] for b in blocos] == ["10/12", "31/12"]
    assert ap.ultimo_bloco(RISCO + " | " + velho + " | " + BLOCO)["hash"] == "a1b2c3"


def test_bloco_escrito_torto_aparece_mesmo_assim():
    antes, [b] = ap.separar("texto | [PROF suspeita] sem data nem versão")
    assert antes == "texto" and b["veredito"] == "SUSPEITA" and b["classe"] == "suspeita"
    _, [b] = ap.separar("[PROF 31/12 v2 #abcdef] sem veredito")
    assert b["veredito"] == "" and b["classe"] == "sem"


def test_o_bloco_nao_conta_como_risco():
    """O filtro de risco (SQL_RISCO) não foi tocado e procura "COM RISCO" na
    coluna inteira; o bloco nunca tem essa expressão — então uma SP só com o
    bloco continua fora do filtro."""
    from app.apps.analisesps import consultas
    assert "COM RISCO" in consultas.SQL_RISCO.upper()
    assert "COM RISCO" not in BLOCO.upper()


# ---------------------------------------------------------------------------
# A ficha, com banco de verdade
# ---------------------------------------------------------------------------
@pytest.mark.banco
def test_a_FICHA_mostra_o_bloco_com_e_sem_risco_e_o_link_so_vem_do_risco(banco_acesso, app):  # noqa: F811
    from tests.test_analisesps_banco import semear, sp
    achado_com_numero = BLOCO.replace("houve reajuste?", "igual à SP 1499999999?")
    semear([
        sp("1400000001", analise_ia=RISCO + " | " + achado_com_numero),
        sp("1400000002", analise_ia="Sem risco aparente | " + BLOCO.replace("ATENÇÃO", "OK")),
        sp("1400000003", analise_ia="Sem risco aparente"),
    ])
    with app.test_client() as cliente:
        cliente.post("/analisesps/entrar", data={"senha": SENHA_MESTRE_OPERADOR})
        com_risco = cliente.get("/analisesps/sp/1400000001").get_data(as_text=True)
        sem_risco = cliente.get("/analisesps/sp/1400000002").get_data(as_text=True)
        sem_bloco = cliente.get("/analisesps/sp/1400000003").get_data(as_text=True)
        modal = cliente.get("/analisesps/sp/1400000002?modal=1").get_data(as_text=True)
    # Com risco: as duas caixas; o aviso vermelho traz só o texto de antes.
    assert "Análise profunda de 31/12" in com_risco and "Risco de duplicidade" in com_risco
    aviso = com_risco[com_risco.index("Risco de duplicidade"):]
    aviso = aviso[:aviso.index("</div>")]
    assert "[PROF" not in aviso and "1490000001" in aviso
    # O número dentro dos achados NÃO vira "lançamento apontado".
    assert "open-cards/1490000001" in com_risco
    assert "open-cards/1499999999" not in com_risco
    # Sem risco: o bloco aparece; o aviso vermelho não.
    assert "Análise profunda de 31/12" in sem_risco and 'prof-ok' in sem_risco
    assert "Risco de duplicidade" not in sem_risco
    assert "Análise profunda" in modal
    # Sem bloco: nada muda.
    assert "Análise profunda" not in sem_bloco


@pytest.mark.banco
def test_a_LISTA_poe_o_selo_analisada_sem_consulta_a_mais(banco_acesso, app):  # noqa: F811
    """31/12/2026, etapa 2: o selo "analisada dd/mm" na lista, lido da AL que a
    lista já traz — e a busca livre continua sem olhar a AL."""
    from app.apps.analisesps import consultas
    from tests.test_analisesps_banco import semear, sp
    semear([
        sp("1400000011", credor="CREDOR SELO", status_pgt="Pagar",
           analise_ia="Sem risco aparente | " + BLOCO),
        sp("1400000012", credor="CREDOR SELO", status_pgt="Pagar",
           analise_ia="Sem risco aparente"),
    ])
    with app.test_client() as cliente:
        cliente.post("/analisesps/entrar", data={"senha": SENHA_MESTRE_OPERADOR})
        html = cliente.get("/analisesps/solicitacoes?f=1&busca=credor selo",
                           follow_redirects=True).get_data(as_text=True)
        lote = cliente.get("/analisesps/lote").status_code
    assert "analisada 31/12" in html and "selo prof-atencao" in html
    assert html.count("analisada 31/12") == 1, "só a SP que tem o bloco"
    assert lote == 200
    # A busca livre não passou a olhar a AL: achar pelo texto do bloco não acha.
    assert consultas.listar({"busca": "reajuste"}) == []
    assert "analise_ia" not in consultas.CAMPOS_BUSCA


@pytest.mark.banco
def test_REMOVER_RISCO_preserva_o_bloco_de_cada_SP(banco_acesso, app):  # noqa: F811
    """31/12/2026, etapa 3: "Remover risco" troca o texto da IA de duplicidade por
    "SEM RISCO (revisado…)" e devolve, no fim, o bloco [PROF] da própria SP."""
    from app.apps.analisesps.db import consultar
    from tests.test_analisesps_banco import semear, sp
    outro = BLOCO.replace("#a1b2c3", "#ffffff").replace("ATENÇÃO", "SUSPEITA")
    semear([
        sp("1400000021", analise_ia=RISCO + " | " + BLOCO),
        sp("1400000022", analise_ia=RISCO + " | " + outro),
        sp("1400000023", analise_ia=RISCO),
    ])
    with app.test_client() as cliente:
        cliente.post("/analisesps/entrar", data={"senha": SENHA_MESTRE_OPERADOR})
        r = cliente.post("/analisesps/api/sem-risco",
                         json={"ids": ["1400000021", "1400000022", "1400000023"]}).get_json()
    assert r["ok"] and r["alteradas"] == 3
    al = dict(consultar("SELECT id, analise_ia FROM analisesps.sps "
                        " WHERE id IN ('1400000021','1400000022','1400000023')"))
    for sp_id, bloco in (("1400000021", BLOCO), ("1400000022", outro)):
        antes, blocos = ap.separar(al[sp_id])
        assert antes.startswith("SEM RISCO (revisado") and "COM RISCO" not in al[sp_id].upper()
        assert [b["bruto"] for b in blocos] == [bloco], sp_id
    assert al["1400000023"].startswith("SEM RISCO") and "[PROF" not in al["1400000023"]
    # A fila leva para a planilha o texto de CADA SP, com o bloco dela.
    fila = dict(consultar("SELECT sp_id, valor FROM analisesps.fila WHERE coluna = 'analise_ia' "
                          "  AND sp_id IN ('1400000021','1400000022')"))
    assert fila["1400000021"].endswith(BLOCO) and fila["1400000022"].endswith(outro)


# ---------------------------------------------------------------------------
# Etapas 4 e 5 — as consultas do operador (só leitura)
# ---------------------------------------------------------------------------
@pytest.fixture(scope="session")
def _schema_ponto(banco):
    """O schema `ponto` pela migração de verdade (o mesmo jeito do conector).
    Não derruba no fim: outros arquivos sobem o mesmo schema."""
    from app.apps.ponto import migracoes_runner
    resultado = migracoes_runner.aplicar_pendentes()
    assert not resultado["erro"], resultado
    return True


def _cenario_ponto():
    """Duas obras, três pessoas, batidas em dias relativos a hoje (data fixa em
    teste é bomba-relógio — CLAUDE.md). Devolve o que limpar depois."""
    import datetime as dt
    from app.apps.analisesps.db import conexao
    hoje = dt.date.today()
    d1, d2 = hoje - dt.timedelta(days=3), hoje - dt.timedelta(days=2)
    with conexao() as con:
        obras = []
        for cod in ("TSTPONTOA", "TSTPONTOB"):
            cur = con.execute("INSERT INTO public.obras (codigo, nome, status, data_inicio) "
                              "VALUES (?, ?, 'EM_ANDAMENTO', ?) RETURNING id",
                              (cod, "Obra " + cod, hoje - dt.timedelta(days=90)))
            obras.append(cur.fetchone()[0])
        pessoas = []
        for nome, cpf in (("ANA TESTE", "529.982.247-25"), ("BIA TESTE", "390.533.447-05"),
                          ("CAIO TESTE", "111.444.777-35")):
            cur = con.execute("INSERT INTO public.colaboradores (nome, cpf, situacao, etapa, obra_id) "
                              "VALUES (?, ?, 'ATIVO', 'CONCLUIDO', ?) RETURNING id", (nome, cpf, obras[0]))
            pessoas.append(cur.fetchone()[0])
        nsr = con.execute("SELECT coalesce(max(nsr),0) FROM ponto.marcacoes").fetchone()[0]
        batidas = [  # (pessoa, obra, dia, status)
            (0, 0, d1, "VALIDA"), (0, 0, d1, "VALIDA"),          # duas batidas, um dia
            (0, 0, d2, "VALIDA"), (1, 0, d1, "VALIDA"),
            (1, 0, d2, "REJEITADA"),                              # rejeitada não conta
            (2, 1, d1, "VALIDA")]
        for i, (p, o, d, st) in enumerate(batidas, start=1):
            con.execute("INSERT INTO ponto.marcacoes (nsr, colaborador_id, obra_id, data_referencia, "
                        " timestamp_servidor, origem, status, hash_encadeado) "
                        "VALUES (?, ?, ?, ?, now(), 'PWA', ?, ?)",
                        (nsr + i, pessoas[p], obras[o], d, st, f"hash-tst-{nsr + i}"))
        con.commit()
    return obras, pessoas, d1, d2


def _limpar_ponto(obras, pessoas):
    from app.apps.analisesps.db import conexao
    with conexao() as con:
        con.execute("DELETE FROM ponto.marcacoes WHERE obra_id = ANY(?)", (obras,))
        con.execute("DELETE FROM public.colaboradores WHERE id = ANY(?)", (pessoas,))
        con.execute("DELETE FROM public.obras WHERE id = ANY(?)", (obras,))
        con.commit()


@pytest.mark.banco
def test_PONTO_POR_OBRA_conta_pessoa_uma_vez_por_dia_e_ignora_rejeitada(_schema_ponto, banco_acesso):  # noqa: F811
    from app.apps.analisesps import ponto_por_obra as ppo
    obras, pessoas, d1, d2 = _cenario_ponto()
    try:
        r = ppo.resumo(d1, d2)
        por = {o["obra"]: o for o in r["obras"]}
        a = por["TSTPONTOA"]
        assert (a["pessoas"], a["pessoa_dias"], a["dias_com_batida"]) == (2, 3, 2)
        assert a["media_pessoas_dia"] == 1.5
        assert por["TSTPONTOB"]["pessoa_dias"] == 1
        det = ppo.detalhe("tstpontoa", d1, d2)
        assert [(p["nome"], p["dias"]) for p in det["pessoas"]] == [("ANA TESTE", 2), ("BIA TESTE", 1)]
        assert [d["pessoas"] for d in det["por_dia"]] == [2, 1] and det["pessoa_dias"] == 3
        with pytest.raises(ppo.ErroDoPonto):
            ppo.resumo(d1 - __import__("datetime").timedelta(days=400), d2)
    finally:
        _limpar_ponto(obras, pessoas)


@pytest.mark.banco
def test_CONSULTAS_historico_ultima_e_ponto_na_tela_e_em_json(_schema_ponto, banco_acesso, app):  # noqa: F811
    import datetime as dt
    from tests.test_analisesps_banco import semear, sp
    hoje = dt.date.today()
    mes_passado = (hoje.replace(day=1) - dt.timedelta(days=1)).replace(day=10)
    br = lambda d: d.strftime("%d/%m/%Y")
    semear([
        sp("1400000031", credor="Restaurante São João", centro_custo="OBRAX", tipo_despesa="Alimentação",
           valor="100,00", status_pgt="Pago", vencimento=br(mes_passado), data_pagamento=br(mes_passado),
           solicitacao=br(mes_passado)),
        sp("1400000032", credor="RESTAURANTE SAO JOAO", centro_custo="OBRAX", tipo_despesa="Alimentação",
           valor="150,00", status_pgt="Pagar", vencimento=br(hoje), solicitacao=br(hoje)),
        sp("1400000033", credor="OUTRO", centro_custo="OBRAY", tipo_despesa="Material",
           valor="999,00", status_pgt="Cancelado", vencimento=br(hoje), solicitacao=br(hoje)),
    ])
    obras, pessoas, d1, d2 = _cenario_ponto()
    try:
        with app.test_client() as cliente:
            cliente.post("/analisesps/entrar", data={"senha": SENHA_MESTRE_OPERADOR})
            h = cliente.get("/analisesps/consultas?aba=historico&por=credor&q=sao joao&meses=3&formato=json").get_json()
            u = cliente.get("/analisesps/consultas?aba=ultima&formato=json").get_json()
            p = cliente.get(f"/analisesps/consultas?aba=ponto&de={d1}&ate={d2}&formato=json").get_json()
            telas = [cliente.get(f"/analisesps/consultas?aba={a}").status_code
                     for a in ("historico", "ultima", "ponto")]
            csv = cliente.get("/analisesps/exportar?f=1").get_data(as_text=True)
        assert h["ok"] and {r["nome"] for r in h["ranking"]} == {"Restaurante São João", "RESTAURANTE SAO JOAO"}, \
            "acento e maiúscula não importam — e cada grafia aparece como está"
        assert all(len(s["por_mes"]) == 3 for s in h["series"])
        obra_x = next(o for o in u["obras"] if o["obra"] == "OBRAX")
        assert obra_x["sps"] == 2 and obra_x["em_aberto"] == 1 and obra_x["dias_desde_a_ultima"] == 0
        assert all(o["obra"] != "OBRAY" for o in u["obras"]), "cancelada fica de fora"
        assert any(o["obra"] == "TSTPONTOA" and o["pessoa_dias"] == 3 for o in p["obras"])
        assert telas == [200, 200, 200]
        assert csv.splitlines()[0].rstrip().endswith("Card;Anexos") or "Card" in csv.splitlines()[0]
    finally:
        _limpar_ponto(obras, pessoas)


# ---------------------------------------------------------------------------
# Etapa 6 — a página do operador (manual + caderno)
# ---------------------------------------------------------------------------
@pytest.mark.banco
def test_PAGINA_DO_OPERADOR_grava_desfaz_e_refaz_o_caderno(banco_acesso, app):  # noqa: F811
    from app.apps.analisesps import operador_financeiro as op
    from tests.test_analisesps_usuarios_banco import SENHA_MESTRE_CONSULTA
    with app.test_client() as cliente:
        # Consulta BASTA: o login do agente pode ser só de consulta.
        cliente.post("/analisesps/entrar", data={"senha": SENHA_MESTRE_CONSULTA})
        pagina = cliente.get("/analisesps/operador-ia").get_data(as_text=True)
        assert "Manual do operador" in pagina and "ANÁLISE PROFUNDA" in pagina
        assert "Ainda vazio" in pagina
        r1 = cliente.post("/analisesps/operador-ia/caderno", data={"caderno": "versão 1"})
        r2 = cliente.post("/analisesps/operador-ia/caderno", data={"caderno": "versão 2\r\nlinha"})
        assert r1.status_code == 302 and r2.status_code == 302
        assert op.caderno()["texto"] == "versão 2\nlinha" and op.caderno()["tem_anterior"]
        cliente.post("/analisesps/operador-ia/caderno", data={"acao": "desfazer"})
        assert op.caderno()["texto"] == "versão 1"
        cliente.post("/analisesps/operador-ia/caderno", data={"acao": "desfazer"})
        assert op.caderno()["texto"] == "versão 2\nlinha", "desfazer de novo refaz"
        depois = cliente.get("/analisesps/operador-ia?salvo=1").get_data(as_text=True)
        assert "Última gravação" in depois and "Caderno gravado" in depois
        # A consulta NÃO ganhou poder de alterar SP por causa disso.
        assert cliente.post("/analisesps/api/sem-risco", json={"ids": ["1"]}).status_code == 403
    with pytest.raises(ValueError):
        op.gravar_caderno("x" * (op.LIMITE_CADERNO + 1))


def test_o_MANUAL_existe_e_traz_as_regras_que_nao_podem_faltar():
    from app.apps.analisesps import operador_financeiro as op
    texto = op.manual()
    for pedaco in ("[PROF dd/mm vN #hash VEREDITO]", "COM RISCO", "coluna V (carimbo)",
                   "Alimentação × ponto", "só observe e relate", "aba=ponto"):
        assert pedaco in texto, pedaco
