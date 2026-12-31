# -*- coding: utf-8 -*-
"""
AUDITORIA DE CONCILIAÇÃO com banco de verdade (22/12/2026) — os critérios de
aceite da especificação (seção 14). O Dropbox e o OMIE são dublados; o resto —
leitura, consolidação, cobertura, prova do saldo, casamento, conta do mês,
fila e telas — é o de verdade. Dados INVENTADOS, datas relativas a hoje.
"""
import datetime as dt
import hashlib
from decimal import Decimal as D

import pytest

from tests.test_analisesps_auditoria_conciliacao import ofx_bradesco, ofx_sicredi
from tests.test_analisesps_conciliacao_banco import (  # noqa: F401 — fixtures
    app, banco_acesso, banco_conc, conta_de_teste)

pytestmark = pytest.mark.banco

HOJE = dt.date.today()


def _mes(n):
    """O primeiro dia do mês, `n` meses antes do atual."""
    d = HOJE.replace(day=1)
    for _ in range(n):
        d = (d - dt.timedelta(days=1)).replace(day=1)
    return d


def _dia(mes, n):
    from app.apps.analisesps.auditoria_conciliacao import fim_do_mes
    return min(mes.replace(day=n), fim_do_mes(mes))


def _f(d):
    return d.strftime("%Y%m%d")


class Entrada:
    def __init__(self, caminho, conteudo):
        self.path_display = caminho
        self.name = caminho.rsplit("/", 1)[-1]
        self.size = len(conteudo)
        self.content_hash = hashlib.sha256(conteudo).hexdigest()
        self.server_modified = dt.datetime(2026, 1, 1)


class DropboxFalso:
    def __init__(self):
        self.arquivos = {}
        self.baixados = []

    def files_list_folder(self, caminho, recursive=True):
        class R:
            pass
        r = R()
        r.entries = [Entrada(c, b) for c, b in self.arquivos.items()
                     if c.lower().startswith(caminho.lower() + "/")]
        r.has_more = False
        return r

    def files_download(self, caminho):
        self.baixados.append(caminho)

        class C:
            content = self.arquivos[caminho]
        return None, C()


class OmieFalso:
    """Responde o `ListarExtrato` a partir de uma lista de movimentos."""

    def __init__(self, saldo_inicial, movimentos):
        self.saldo_inicial = D(saldo_inicial)
        self.movimentos = movimentos       # (data, valor, cliente, situacao)
        self.pedidos = []

    def __call__(self, codigo, de, ate, cliente=None):
        self.pedidos.append((de, ate))
        antes = sum((D(v) for d, v, _c, _s in self.movimentos if d < de), D("0"))
        dentro = [(d, D(v), c, s) for d, v, c, s in self.movimentos if de <= d <= ate]
        anterior = self.saldo_inicial + antes
        return {"resposta": {
            "nSaldoAnterior": float(anterior),
            "nSaldoAtual": float(anterior + sum((v for _d, v, _c, _s in dentro), D("0"))),
            "listaMovimentos": [{"dDataLancamento": d.strftime("%d/%m/%Y"),
                                 "nValorDocumento": float(abs(v)),
                                 "cNatureza": "P" if v < 0 else "R", "cSituacao": s,
                                 "cDesCliente": c, "cNumero": ""}
                                for d, v, c, s in dentro]}}


def _entrar(cliente):
    from tests.test_analisesps_usuarios_banco import SENHA_MESTRE_OPERADOR
    cliente.post("/analisesps/entrar", data={"senha": SENHA_MESTRE_OPERADOR})


M1, M2, M3 = _mes(3), _mes(2), _mes(1)
PASTA = "/BWS FINANCEIRO/EXTRATOS/SICREDI LC 92945-8"


def _cenario(monkeypatch, omie_movs=None):
    """Conta "SCI 92945" com três meses de OFX (período declarado e saldo no fim)."""
    from app.apps.analisesps import auditoria_conciliacao as aud
    from app.apps.analisesps import conciliacao_comparar as cc
    conta_id = conta_de_teste(nome="SCI 92945", banco="Sicredi", numero="92945",
                              ofx_bankid="748", ofx_acctid="22050000000929458",
                              omie_conta_corrente="4242")
    assert aud.semear("TESTE") == 1
    aud.gravar_conta(conta_id, {"pasta": "SICREDI LC 92945-8", "auditar_desde": M1.isoformat(),
                                "incluir_aplicacoes": "1", "ativa": "1"}, "TESTE")
    darfs = [(_f(_dia(M1, 15)), "-10.00", "99", "DARF")] * 12
    m1 = [(_f(_dia(M1, 3)), "-100.00", "1", "PIX FORNECEDOR A"),
          (_f(_dia(M1, 10)), "500.00", "2", "TED RECEBIDA")] + darfs
    m2 = [(_f(_dia(M2, 5)), "-200.00", "3", "PIX FORNECEDOR B"),
          (_f(_dia(M2, 12)), "22352.21", "4", "TED ESTADO DE PERNAMBUCO"),
          (_f(_dia(M2, 20)), "-2650.00", "5", "PIX JOSE")]
    m3 = [(_f(_dia(M3, 7)), "-300.00", "6", "PIX FORNECEDOR C")]
    saldo1 = D("1000") - 100 + 500 - 120
    saldo2 = saldo1 - 200 + D("22352.21") - 2650
    saldo3 = saldo2 - 300
    dbx = DropboxFalso()
    from app.apps.analisesps.auditoria_conciliacao import fim_do_mes
    for mes, linhas, saldo in ((M1, m1, saldo1), (M2, m2, saldo2), (M3, m3, saldo3)):
        dbx.arquivos[f"{PASTA}/{mes:%Y}/Sicredi {mes:%m.%Y}.ofx"] = ofx_sicredi(
            linhas, _f(mes), _f(fim_do_mes(mes)), f"{saldo:.2f}")
    omie = OmieFalso("1000", omie_movs if omie_movs is not None else [
        (_dia(M1, 3), "-100", "FORNECEDOR A", "Conciliado"),
        (_dia(M1, 10), "500", "CLIENTE", "Conciliado")] +
        [(_dia(M1, 15), "-10", "RECEITA FEDERAL", "Conciliado")] * 12 + [
        (_dia(M2, 5), "-200", "FORNECEDOR B", "Conciliado"),
        (_dia(M2, 25), "-77", "BAIXA SEM PAGAMENTO", "Conciliado"),
        (_dia(M3, 9), "-300", "FORNECEDOR C", "Não conciliado")])
    monkeypatch.setattr(cc, "buscar_no_omie", omie)
    # A linha de trabalho de verdade não liga nos testes: as tarefas rodam na hora.
    from app.apps.analisesps import auditoria_conciliacao_fila as fila
    monkeypatch.setattr(fila, "acordar", lambda: False)
    return conta_id, dbx, omie


def _rodar(tipo, conta_id, dbx=None, parametros=None):
    """Roda uma tarefa da fila na hora (sem a linha de trabalho)."""
    from app.apps.analisesps import auditoria_conciliacao_fila as fila
    tid = fila.pedir(tipo, conta_id, "TESTE", parametros or {}, acordar_ja=False)
    fila.executar(tid, tipo, conta_id, parametros or {}, {}, "TESTE",
                  cliente_omie=object(), cliente_dropbox=dbx)
    return tid


def _tudo(conta_id, dbx):
    _rodar("pasta", conta_id, dbx)
    _rodar("omie", conta_id, parametros={"de": M1.isoformat()})
    _rodar("analise", conta_id)


def _meses(conta_id):
    from app.apps.analisesps import auditoria_conciliacao as aud
    return {m["mes"]: m for m in aud.meses_da_conta(conta_id)}


def test_o_fluxo_inteiro_prova_o_saldo_e_acha_onde_a_diferenca_nasceu(banco_conc, monkeypatch):
    from app.apps.analisesps import auditoria_conciliacao as aud
    conta_id, dbx, _omie = _cenario(monkeypatch)
    _tudo(conta_id, dbx)
    meses = _meses(conta_id)

    # M1: tudo casou, inclusive os doze DARFs iguais e legítimos.
    assert meses[M1]["casados"] == 14
    assert meses[M1]["situacao"] == "limpo", meses[M1]
    assert meses[M1]["prova_banco"] == "provado"
    # M2: o caso da especificação — duas só no banco, uma só no OMIE.
    m2 = meses[M2]
    assert (m2["so_banco_qtd"], m2["so_banco_valor"]) == (2, D("19702.21"))
    assert (m2["so_omie_qtd"], m2["so_omie_valor"]) == (1, D("-77.00"))
    assert m2["variacao"] == D("-77.00") - D("19702.21")
    assert m2["residuo"] == 0
    # M3: mesmo valor com dois dias de diferença casa sozinho.
    assert meses[M3]["casados"] == 1 and meses[M3]["variacao"] == 0
    # A diferença de abertura mais as variações dá a diferença atual.
    com = [m for m in sorted(meses) if meses[m]["variacao"] is not None]
    abertura = meses[com[0]]["diferenca"] - meses[com[0]]["variacao"]
    assert abertura + sum(meses[m]["variacao"] for m in com) == meses[com[-1]]["diferenca"]
    # A baixa "Conciliado" no OMIE sem nada no banco é o alarme mais sério.
    pend = {(p["lado"], p["valor"]): p for p in aud.pendencias_do_mes(conta_id, M2)}
    assert pend[("omie", D("-77.00"))]["gravidade"] == 3
    assert "CONCILIADO" in pend[("omie", D("-77.00"))]["causa"]
    # O saldo a saldo: o dia em que a diferença muda aparece.
    dias = aud.dias_da_conta(conta_id, M2, aud.fim_do_mes(M2))
    assert any(d["variacao"] for d in dias)


def test_reler_a_pasta_duas_vezes_nao_muda_nada_e_nao_baixa_de_novo(banco_conc, monkeypatch):
    from app.apps.analisesps import auditoria_conciliacao as aud
    conta_id, dbx, _omie = _cenario(monkeypatch)
    _rodar("pasta", conta_id, dbx)
    antes = len(aud.linhas_do_banco(conta_id))
    baixados = len(dbx.baixados)
    _rodar("pasta", conta_id, dbx)
    assert len(aud.linhas_do_banco(conta_id)) == antes == 18
    assert len(dbx.baixados) == baixados, "arquivo já lido não é baixado de novo"


def test_arquivos_sobrepostos_nao_duplicam_e_os_iguais_do_dia_ficam_todos(banco_conc, monkeypatch):
    from app.apps.analisesps import auditoria_conciliacao as aud
    conta_id, dbx, _omie = _cenario(monkeypatch)
    # Um segundo download do mesmo mês, sem período (como o Bradesco), com os
    # mesmos doze DARFs e mais um lançamento novo.
    dbx.arquivos[f"{PASTA}/outro download.ofx"] = ofx_bradesco(
        [(_f(_dia(M1, 15)), "-10,00", "99", "DARF")] * 12 +
        [(_f(_dia(M1, 16)), "-1,00", "77", "TARIFA")], conta="22050000000929458")
    _rodar("pasta", conta_id, dbx)
    linhas = aud.linhas_do_banco(conta_id)
    darfs = [l for l in linhas if l["valor"] == D("-10.00")]
    assert len(darfs) == 12, "12 e 12 são 12 — nem 24, nem 1"
    assert any(l["valor"] == D("-1.00") for l in linhas)


def test_arquivo_de_outra_conta_na_pasta_e_recusado(banco_conc, monkeypatch):
    from app.apps.analisesps import auditoria_conciliacao as aud
    conta_id, dbx, _omie = _cenario(monkeypatch)
    dbx.arquivos[f"{PASTA}/errado.ofx"] = ofx_bradesco(
        [(_f(_dia(M1, 4)), "-5,00", "1", "X")], conta="50024")
    _rodar("pasta", conta_id, dbx)
    errado = [a for a in aud.arquivos(conta_id) if a["caminho"].endswith("errado.ofx")][0]
    assert errado["situacao"] == "recusado" and "50024" in errado["avisos"]
    assert not any(l["valor"] == D("-5.00") for l in aud.linhas_do_banco(conta_id))


def test_mes_sem_extrato_nao_vira_erro_do_OMIE_e_entra_em_extratos_a_baixar(banco_conc, monkeypatch):
    from app.apps.analisesps import auditoria_conciliacao as aud
    conta_id, dbx, _omie = _cenario(monkeypatch)
    del dbx.arquivos[f"{PASTA}/{M3:%Y}/Sicredi {M3:%m.%Y}.ofx"]
    _tudo(conta_id, dbx)
    m3 = _meses(conta_id)[M3]
    assert m3["extrato"] == "sem_extrato" and m3["situacao"] == "sem_extrato"
    assert not [p for p in aud.pendencias_do_mes(conta_id, M3) if p["lado"] == "omie"]
    baixar = {b["mes"]: b for b in aud.extratos_a_baixar(conta_id)}
    assert M3 in baixar and baixar[M3]["nome"].endswith(f"{M3:%Y-%m}.OFX")


def test_o_OMIE_que_manda_esperar_poe_a_tarefa_de_volta_e_ela_retoma_sem_repetir_bloco(
        banco_conc, monkeypatch):
    from app.apps.analisesps import auditoria_conciliacao_fila as fila
    from app.apps.analisesps import conciliacao_comparar as cc
    from app.apps.analisesps.db import consultar_um
    from app.apps.painel.sync.omie_client import OmieBloqueada
    conta_id, dbx, omie = _cenario(monkeypatch)
    monkeypatch.setattr("app.apps.analisesps.auditoria_conciliacao.MESES_POR_BLOCO", 1)
    parametros = {"de": M1.isoformat(), "ate": (M3 - dt.timedelta(days=1)).isoformat()}
    chamadas = []

    def bloqueia_no_segundo(codigo, de, ate, cliente=None):
        chamadas.append(de)
        if len(chamadas) == 2:
            raise cc.ErroDoExtrato("O OMIE não respondeu") from OmieBloqueada(120, "REDUNDANT")
        return omie(codigo, de, ate)
    monkeypatch.setattr(cc, "buscar_no_omie", bloqueia_no_segundo)
    tid = fila.pedir("omie", conta_id, "TESTE", parametros, acordar_ja=False)
    fila.executar(tid, "omie", conta_id, parametros, {}, "TESTE", cliente_omie=object())
    situacao, esperar, passos = consultar_um(
        "SELECT situacao, esperar_ate, passos FROM analisesps.auditoria_tarefa WHERE id = ?", (tid,))
    assert situacao == "na_fila" and esperar is not None
    assert [b["situacao"] for b in passos["blocos"]] == ["ok", "falta"]
    # Retoma de onde parou (como faria depois de um reinício): o 1º bloco não é relido.
    fila.executar(tid, "omie", conta_id, parametros, passos, "TESTE", cliente_omie=object())
    assert chamadas == [M1, M2, M2]
    assert consultar_um("SELECT situacao FROM analisesps.auditoria_tarefa WHERE id = ?",
                        (tid,))[0] == "feita"


def test_corrigido_no_OMIE_some_das_pendencias_depois_de_reler_e_o_mes_fica_limpo(
        banco_conc, monkeypatch):
    from app.apps.analisesps import auditoria_conciliacao as aud
    conta_id, dbx, omie = _cenario(monkeypatch)
    _tudo(conta_id, dbx)
    assert _meses(conta_id)[M2]["situacao"] == "pendencias"
    # Alguém corrigiu no OMIE: lançou as duas e excluiu a baixa sem pagamento.
    omie.movimentos = [m for m in omie.movimentos if m[1] != "-77"] + [
        (_dia(M2, 12), "22352.21", "ESTADO DE PERNAMBUCO", "Conciliado"),
        (_dia(M2, 20), "-2650", "JOSE", "Conciliado")]
    from app.apps.analisesps.auditoria_conciliacao import fim_do_mes
    _rodar("omie", conta_id, parametros={"de": M2.isoformat(), "ate": fim_do_mes(M2).isoformat()})
    _rodar("analise", conta_id)
    meses = _meses(conta_id)
    assert meses[M2]["situacao"] == "limpo", meses[M2]
    assert not aud.pendencias_do_mes(conta_id, M2)
    # O mês seguinte vinha da leitura antiga: a conta fecha (encadeada) e avisa.
    assert meses[M3]["residuo"] == 0
    assert "releia" in meses[M3]["mudou_omie"]


def test_decisoes_de_gente_sobrevivem_a_reanalise(banco_conc, monkeypatch):
    from app.apps.analisesps import auditoria_conciliacao as aud
    conta_id, dbx, _omie = _cenario(monkeypatch)
    _tudo(conta_id, dbx)
    pend = aud.pendencias_do_mes(conta_id, M2)
    banco = [p for p in pend if p["lado"] == "banco" and p["valor"] == D("-2650.00")][0]
    omie = [p for p in pend if p["lado"] == "omie"][0]
    with pytest.raises(ValueError):
        aud.marcar_pendencia(banco["id"], conta_id, "justificado", "", "", "TESTE")
    outra = [p for p in pend if p["lado"] == "banco" and p["valor"] != D("-2650.00")][0]
    aud.marcar_pendencia(outra["id"], conta_id, "justificado", "aporte do estado", "", "TESTE")
    aud.casar_a_mao(conta_id, [banco["chave"]], [omie["chave"]], "TESTE")
    _rodar("analise", conta_id)
    depois = {p["chave"]: p for p in aud.pendencias_do_mes(conta_id, M2)}
    assert banco["chave"] not in depois and omie["chave"] not in depois
    assert depois[outra["chave"]]["situacao"] == "justificado"
    m2 = _meses(conta_id)[M2]
    # "Justificado" tira da fila, mas não muda a conta.
    assert m2["variacao"] != 0 and m2["residuo"] == 0
    assert m2["valor_dif_qtd"] == 1


def test_a_conciliacao_do_dia_a_dia_nao_e_tocada(banco_conc, monkeypatch):
    from app.apps.analisesps.db import consultar_um
    conta_id, dbx, _omie = _cenario(monkeypatch)

    def contar():
        return consultar_um("SELECT (SELECT count(*) FROM analisesps.conciliacao_extrato), "
                            "       (SELECT count(*) FROM analisesps.conciliacao_arquivo)")
    antes = contar()
    _tudo(conta_id, dbx)
    assert contar() == antes


def test_as_telas_abrem(banco_conc, app, monkeypatch):
    conta_id, dbx, _omie = _cenario(monkeypatch)
    _tudo(conta_id, dbx)
    with app.test_client() as cliente:
        _entrar(cliente)
        for url in ("/analisesps/conciliacao/auditoria",
                    f"/analisesps/conciliacao/auditoria/conta?conta_id={conta_id}",
                    f"/analisesps/conciliacao/auditoria/conta?conta_id={conta_id}"
                    f"&de={M2.isoformat()}&ate={M3.isoformat()}",
                    f"/analisesps/conciliacao/auditoria/mes?conta_id={conta_id}&mes={M2:%Y-%m}",
                    f"/analisesps/conciliacao/auditoria/mes?conta_id={conta_id}&mes={M2:%Y-%m}&dias=todos"):
            resposta = cliente.get(url)
            assert resposta.status_code == 200, url
        conta_html = cliente.get(f"/analisesps/conciliacao/auditoria/conta?conta_id={conta_id}"
                                 ).get_data(as_text=True)
        assert "Falta o saldo de abertura" in conta_html, "os extratos não vêm desde a abertura"
        html = cliente.get(f"/analisesps/conciliacao/auditoria/mes?conta_id={conta_id}"
                           f"&mes={M2:%Y-%m}").get_data(as_text=True)
        assert "22.352,21" in html and "Saldo a saldo" in html
        planilha = cliente.get(f"/analisesps/conciliacao/auditoria/exportar?conta_id={conta_id}")
        assert planilha.status_code == 200 and planilha.data[:2] == b"PK"
        r = cliente.post("/analisesps/conciliacao/auditoria/ancora",
                         json={"conta_id": conta_id, "data": M1.isoformat(), "saldo": "1.000,00"})
        assert r.get_json()["ok"]
