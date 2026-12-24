"""A lista fixa de pendências da sincronia (21/12/2026).

O dono: "esses avisos tinham que ficar todos registrados em algum canto pra eu
saber que precisam ser tratados, né? Inclusive dos anexos que não deram certo."
"""
from __future__ import annotations

import pytest
from conftest import como
from sqlalchemy import text
from test_sincronia_omie_banco import _titulo, cenario  # noqa: F401  (fixture)

from app.apps.erp.core.comum.auditoria import ErroValidacao
from app.apps.erp.core.titulos import pendencias_sincronia as ps
from app.apps.erp.core.titulos import sincronia_omie as so

pytestmark = pytest.mark.banco


def _abertas(s, tipo=None):
    return [i for i in ps.listar(s)["itens"] if tipo is None or i["tipo"] == tipo]


def test_a_pendencia_fica_na_lista_e_sai_sozinha_quando_a_traducao_chega(cenario):  # noqa: F811
    s = cenario["s"]
    so.sincronizar(s, cenario["id"], cenario["quem"], ensaio=True)
    assert _abertas(s) == []                       # o ensaio não grava nada
    so.sincronizar(s, cenario["id"], cenario["quem"])
    p = [i for i in _abertas(s, "PENDENCIA") if (i["sp"] or "").startswith("SP12346")]
    assert len(p) == 1 and "2.02.02" in p[0]["o_que"]
    # a rodada seguinte, com o mesmo problema, não duplica: soma "vezes"
    so.sincronizar(s, cenario["id"], cenario["quem"])
    p2 = [i for i in _abertas(s, "PENDENCIA") if i["id"] == p[0]["id"]]
    assert p2 and p2[0]["vezes"] == 2
    # a pendência de verdade não aceita "resolvido" à mão
    with pytest.raises(ErroValidacao):
        ps.resolver(s, p[0]["id"], cenario["quem"].id)
    so.definir_depara(s, "CATEGORIA", "2.02.02", cenario["cat"].id, cenario["quem"])
    so.sincronizar(s, cenario["id"], cenario["quem"])
    assert not [i for i in _abertas(s) if i["id"] == p[0]["id"]]
    fechada = [i for i in ps.listar(s, abertas=False)["itens"] if i["id"] == p[0]["id"]]
    assert fechada[0]["resolvida_como"] == "SOZINHA"


def test_aviso_resolvido_a_mao_nao_volta_e_o_que_some_sai_sozinho(cenario, monkeypatch):  # noqa: F811
    s = cenario["s"]
    original = so._baixas

    def quebra(s_, cfg, titulo_id, codigo, *a, **k):
        if codigo == 7001:
            s_.execute(text("SELECT 1/0"))
        return original(s_, cfg, titulo_id, codigo, *a, **k)
    monkeypatch.setattr(so, "_baixas", quebra)
    so.sincronizar(s, cenario["id"], cenario["quem"])
    avisos = [i for i in _abertas(s, "AVISO") if "SP12345" in i["o_que"]]
    assert len(avisos) == 1
    ps.resolver(s, avisos[0]["id"], cenario["quem"].id)
    so.sincronizar(s, cenario["id"], cenario["quem"])     # o mesmo aviso de novo
    assert not [i for i in _abertas(s, "AVISO") if "SP12345" in i["o_que"]]
    # um aviso diferente, que some na rodada seguinte, sai sozinho
    ps.anotar(s, tipo="AVISO", chave=f"V|{cenario['id']}|velho", conta_id=cenario["id"], o_que="velho")
    monkeypatch.setattr(so, "_baixas", original)
    so.sincronizar(s, cenario["id"], cenario["quem"])
    assert not [i for i in _abertas(s, "AVISO") if i["o_que"] == "velho"]


def test_arquivo_que_nao_veio_fica_e_sai_quando_vier(cenario):  # noqa: F811
    s = cenario["s"]
    so.definir_depara(s, "CATEGORIA", "2.02.02", cenario["cat"].id, cenario["quem"])
    so.sincronizar(s, cenario["id"], cenario["quem"])
    tid = _titulo(s, "SP12347")["id"]
    itens = [("Nota", "OUTRO", "https://app.pipefy.com/storage/abc/nota.pdf"),
             ("Boleto", "OUTRO", "https://app.pipefy.com/storage/def/boleto.pdf")]
    ps.registrar_arquivos(s, titulo_id=tid, sp="SP12347", itens=itens,
                          trazidos=[{"arquivo": "nota.pdf", "erro": "acima de 20 MB"},
                                    {"arquivo": "boleto.pdf", "id": 1}])
    arq = _abertas(s, "ARQUIVO")
    assert len(arq) == 1 and "nota.pdf" in arq[0]["o_que"] and "20 MB" in arq[0]["o_que"]
    assert arq[0]["titulo_id"] == tid
    ps.registrar_arquivos(s, titulo_id=tid, sp="SP12347", itens=itens[:1],
                          trazidos=[{"arquivo": "nota.pdf", "id": 2}])
    assert _abertas(s, "ARQUIVO") == []


def test_rotas_da_lista(cenario, app_real):  # noqa: F811
    s = cenario["s"]
    ps.anotar(s, tipo="AVISO", chave="V|Pipefy|x", o_que="Pipefy: conferir o card")
    cli = como(app_real, cenario["quem"].id)
    r = cli.get("/erp/api/sincronia-omie/pendencias")
    assert r.status_code == 200 and r.json["contagem"]["AVISO"] == 1
    pid = r.json["itens"][0]["id"]
    assert cli.post(f"/erp/api/sincronia-omie/pendencias/{pid}/resolver").json["ok"]
    assert cli.get("/erp/api/sincronia-omie/pendencias").json["itens"] == []
    r = cli.get("/erp/api/sincronia-omie/pendencias?resolvidas=1").json
    assert r["itens"][0]["resolvida_como"] == "A_MAO"


def test_o_que_falta_se_completa_na_propria_lista():
    """22/12/2026 — o dono: "tem como preparar essa tela pra lançar a partir
    dela?" A lista diz o que escolher ao lado de cada pendência."""
    assert ps.acoes("P|1|MOV55", "sem centro de custo no OMIE — defina a obra "
                    "— no OMIE: saída · 2.10.01 Tarifa") == [{"tipo": "CENTRO", "chave": "MOV55"}]
    # o título: a chave do centro é o código do OMIE, sem o "T"
    assert ps.acoes("P|1|T8123", "sem centro de custo no OMIE") == [{"tipo": "CENTRO", "chave": "8123"}]
    assert ps.acoes("P|1|T8123", "categoria 2.02.02; departamento D9, D10") == [
        {"tipo": "CATEGORIA", "codigo": "2.02.02"},
        {"tipo": "DEPARTAMENTO", "codigo": "D9"}, {"tipo": "DEPARTAMENTO", "codigo": "D10"}]
    assert ps.acoes("P|1|T8123", "categoria (vazia)") == []
    assert ps.acoes("V|1|abc", "categoria 2.02.02") == []      # aviso não tem ação


def test_movimento_sem_obra_mostra_o_que_o_omie_diz_e_completa_pela_lista(cenario):  # noqa: F811
    s = cenario["s"]
    # sem o centro de custo padrão da conta, a tarifa de 12,50 fica sem obra
    s.execute(text("UPDATE sincronia_omie_contas SET obra_padrao_id = NULL WHERE id = :i"),
              {"i": cenario["id"]})
    so.sincronizar(s, cenario["id"], cenario["quem"])
    sem_obra = [i for i in _abertas(s, "PENDENCIA") if "sem centro de custo" in i["o_que"]]
    assert len(sem_obra) == 1
    p = sem_obra[0]
    assert "no OMIE: saída · 2.10.01 Tarifa bancária" in p["o_que"], p["o_que"]
    assert p["acoes"] == [{"tipo": "CENTRO", "chave": "MOV4444"}]
    so.definir_centro(s, [p["acoes"][0]["chave"]], cenario["obra"].id, cenario["quem"])
    so.sincronizar(s, cenario["id"], cenario["quem"])
    assert not [i for i in _abertas(s) if i["id"] == p["id"]]


def test_ver_no_omie_mostra_o_lancamento_inteiro(cenario, app_real):  # noqa: F811
    """22/12/2026 — o dono: "acho que no OMIE tem mais coisa." A lista abre tudo
    o que a cópia do OMIE guardou do lançamento, sem ir ao OMIE."""
    s = cenario["s"]
    s.execute(text("""INSERT INTO painel.movimentos_sem_titulo (cnatureza, ccodcateg, ncodcc, ncodcliente,
                      ddtpagamento, nvalpago, bruto) VALUES ('P', '2.10.01', 1, 55, '15/12/2026', 2064.28,
                      :b)"""), {"b": '{"detalhes": {"nCodMovCC": 90001, "cNumDocFiscal": "NF 778", '
                                    '"cObs": "Seguro da betoneira", "nValorTitulo": 2064.28}, '
                                    '"resumo": {"nValPago": 2064.28, "nJuros": 0}}'})
    s.execute(text("""INSERT INTO painel.movimentos_sem_titulo (cnatureza, ncodcc, nvalpago, bruto)
                      VALUES ('P', 1, 1, '{"detalhes": {"nCodMovCC": 900012}}')"""))
    ps.anotar(s, tipo="PENDENCIA", chave=f"P|{cenario['id']}|MOV90001", conta_id=cenario["id"],
              o_que="sem centro de custo no OMIE")
    pid = _abertas(s, "PENDENCIA")[0]["id"]
    d = ps.do_omie(s, pid)
    tudo = {x["campo"]: x["valor"] for b in d["blocos"] for x in b["itens"]}
    assert tudo["Documento fiscal"] == "NF 778" and tudo["Observação"] == "Seguro da betoneira"
    assert tudo["Favorecido"] == "Casa do Construtor Ltda"
    assert "Juros" not in tudo, "campo zerado não aparece"
    cli = como(app_real, cenario["quem"].id)
    assert cli.get(f"/erp/api/sincronia-omie/pendencias/{pid}/omie").json["achado"]
