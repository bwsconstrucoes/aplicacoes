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
