"""A leitura da caixa de entrada não marca como lido o que não é do agente
(26/11/2026). O dono: *"outros e-mails que não tem nada a ver com os assuntos,
ele está deixando lido. (…) Olha o perigo disso. (…) criar uma pasta agente.
Aí tudo que o agente lesse e ele conseguisse (…) cruzar a informação com o
sistema, ele trazia para a pasta dele (…) e ficava lá como lido. E tudo que ele
não identificasse, ele mantinha na caixa de entrada como não lido."*
"""
from __future__ import annotations

import re

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.banco


def _msg(mid, assunto, corpo):
    return (f"Message-ID: {mid}\r\nFrom: contabilidade@escritorio.com\r\n"
            f"Subject: {assunto}\r\nDate: Wed, 26 Nov 2026 10:00:00 -0300\r\n"
            f"Content-Type: text/plain; charset=utf-8\r\n\r\n{corpo}\r\n").encode()


class CaixaFalsa:
    capabilities = ("IMAP4REV1",)          # como antes do login: não conta que sabe mover
    sabe_mover = True

    def __init__(self, mensagens):
        self.msgs = dict(mensagens)          # uid(bytes) -> bytes
        self.lidas, self.movidas, self.criadas = set(), {}, []

    def uid(self, cmd, *args):
        cmd = cmd.upper()
        if cmd == "SEARCH":
            vivas = [u for u in self.msgs if u not in self.movidas]
            if "UNSEEN" in args:
                vivas = [u for u in vivas if u not in self.lidas]
            return "OK", [b" ".join(vivas)]
        if cmd == "FETCH":
            conjunto, partes = args
            uids = conjunto.split(b",")
            saida = []
            for u in uids:
                bruto = self.msgs[u]
                if b"HEADER.FIELDS" in partes.encode():
                    cab = re.search(rb"Message-ID: [^\r\n]+\r\n", bruto).group(0) + b"\r\n"
                    saida.append((b"1 (UID " + u + b" BODY[HEADER.FIELDS (MESSAGE-ID)] {1}", cab))
                else:
                    assert "PEEK" in partes, "baixar sem PEEK marcaria como lida"
                    saida.append((b"1 (UID " + u + b" BODY[] {1}", bruto))
                saida.append(b")")
            return "OK", saida
        if cmd == "STORE":
            conjunto, op, flags = args
            if "Seen" in flags:
                self.lidas |= set(conjunto.split(b","))
            return "OK", []
        if cmd == "MOVE":
            if not self.sabe_mover:
                return "NO", [b"MOVE nao suportado"]
            conjunto, pasta = args
            for u in conjunto.split(b","):
                self.movidas[u] = pasta
            return "OK", []
        if cmd == "COPY":
            conjunto, pasta = args
            self.copiadas = {u: pasta for u in conjunto.split(b",")}
            return "OK", []
        if cmd == "EXPUNGE":
            for u in args[0].split(b","):
                self.movidas[u] = self.copiadas[u]
            return "OK", []
        raise AssertionError(cmd)

    def list(self):
        return "OK", [b'(\\HasNoChildren) "." INBOX', b'(\\HasNoChildren) "." INBOX.enviadas']

    def create(self, pasta):
        self.criadas.append(pasta)
        return "OK", []

    def subscribe(self, pasta):
        return "OK", []

    def close(self): pass

    def logout(self): pass


def test_o_que_casou_vai_para_a_pasta_do_agente_e_o_resto_fica_nao_lido(sessao_real, monkeypatch):
    from app.apps.erp.core.comum import email_entrada as ee
    s = sessao_real
    pid = s.execute(text("INSERT INTO dp_pedidos (numero, template, situacao) "
                         "VALUES ('CT-09001', 'DEPENDENTE', 'ENVIADO') RETURNING id")).scalar()
    caixa = CaixaFalsa({
        b"11": _msg("<resposta@escritorio>", "Re: [CT-09001] Dependente — FULANO",
                    "Recebido, estamos providenciando."),
        b"12": _msg("<promocao@loja>", "Promoção de Black Friday", "Compre já"),
    })
    monkeypatch.setattr(ee, "configuracao", lambda s_: {"usavel": True})
    monkeypatch.setattr(ee, "_conectar", lambda s_: caixa)
    ee._COLUNA_CORPO.clear()
    r = ee.rodada(s, None, gravar=True)
    assert r["olhou"] == 2
    assert caixa.movidas == {b"11": "INBOX.Agente"}, "só a que casou vai para a pasta"
    assert caixa.criadas == ["INBOX.Agente"]
    assert b"12" not in caixa.lidas, "a que não é do agente fica NÃO LIDA para o DP"
    corpo = s.execute(text("SELECT corpo FROM email_entrada_mensagens "
                           "WHERE pedido_id = :p"), {"p": pid}).scalar()
    assert "estamos providenciando" in corpo, "o texto da resposta fica guardado"
    from app.apps.erp.core import contabilidade as svc_ct
    visto = svc_ct.o_que_voltou(s, pid, "CT-09001")
    assert "estamos providenciando" in visto["respostas"][0]["corpo"], \
        "o pedido mostra o que a contabilidade respondeu"
    # Na rodada seguinte, a não lida que já foi vista não é baixada de novo.
    r2 = ee.rodada(s, None, gravar=True)
    assert r2["olhou"] == 0


def test_ler_sem_gravar_nao_mexe_em_nada(sessao_real, monkeypatch):
    from app.apps.erp.core.comum import email_entrada as ee
    caixa = CaixaFalsa({b"21": _msg("<x@y>", "Qualquer", "texto")})
    monkeypatch.setattr(ee, "configuracao", lambda s_: {"usavel": True})
    monkeypatch.setattr(ee, "_conectar", lambda s_: caixa)
    ee.rodada(sessao_real, None, gravar=False)
    assert not caixa.lidas and not caixa.movidas


def test_servidor_que_nao_move_copia_e_tira_da_entrada(sessao_real, monkeypatch):
    """30/11/2026 — ele: *"o e-mail não foi movido para a pasta agente"*."""
    from app.apps.erp.core.comum import email_entrada as ee
    s = sessao_real
    s.execute(text("INSERT INTO dp_pedidos (numero, template, situacao) "
                   "VALUES ('CT-09002', 'DEPENDENTE', 'ENVIADO')"))
    caixa = CaixaFalsa({b"31": _msg("<r2@escritorio>", "Re: [CT-09002] x", "ok")})
    caixa.sabe_mover = False
    monkeypatch.setattr(ee, "configuracao", lambda s_: {"usavel": True})
    monkeypatch.setattr(ee, "_conectar", lambda s_: caixa)
    ee._COLUNA_CORPO.clear()
    ee.rodada(s, None, gravar=True)
    assert caixa.movidas == {b"31": "INBOX.Agente"}


def test_a_que_casou_antes_e_ficou_na_entrada_vai_para_a_pasta(sessao_real, monkeypatch):
    from app.apps.erp.core.comum import email_entrada as ee
    s = sessao_real
    pid = s.execute(text("INSERT INTO dp_pedidos (numero, template, situacao) "
                         "VALUES ('CT-09003', 'DEPENDENTE', 'ENVIADO') RETURNING id")).scalar()
    s.execute(text("INSERT INTO email_entrada_mensagens (message_id, pedido_id, situacao) "
                   "VALUES ('<antiga@escritorio>', :p, 'CASADA')"), {"p": pid})
    caixa = CaixaFalsa({b"41": _msg("<antiga@escritorio>", "Re: [CT-09003] x", "ok")})
    caixa.lidas.add(b"41")
    monkeypatch.setattr(ee, "configuracao", lambda s_: {"usavel": True})
    monkeypatch.setattr(ee, "_conectar", lambda s_: caixa)
    ee._COLUNA_CORPO.clear()
    r = ee.rodada(s, None, gravar=True)
    assert r["movidas_atrasadas"] == 1 and caixa.movidas == {b"41": "INBOX.Agente"}


def test_a_caixa_se_pesquisa_e_mostra_a_solicitacao(sessao_real, monkeypatch):
    """Ele: *"tem que poder buscar (…) pelo número da SDP, remetente e tal"* e
    *"clicar e abrir a solicitação daqui."*"""
    from app.apps.erp.core.comum import email_entrada as ee
    s = sessao_real
    pid = s.execute(text("INSERT INTO dp_pedidos (numero, template, situacao) "
                         "VALUES ('CT-09011', 'DEPENDENTE', 'ENVIADO') RETURNING id")).scalar()
    s.execute(text("""INSERT INTO email_entrada_mensagens (message_id, de, assunto, pedido_id, situacao)
                      VALUES ('<a@x>', 'contab@escritorio.com', 'Re: [CT-09011] Dependente', :p, 'CASADA'),
                             ('<b@x>', 'loja@promo.com', 'Black Friday', NULL, 'SEM_DONO')"""), {"p": pid})
    assert [m["assunto"] for m in ee.listar_mensagens(s, busca="CT-09011")] == ["Re: [CT-09011] Dependente"]
    assert [m["de"] for m in ee.listar_mensagens(s, busca="promo")] == ["loja@promo.com"]
    assert [m["situacao"] for m in ee.listar_mensagens(s, situacao="SEM_DONO")] == ["SEM_DONO"]
    m = ee.listar_mensagens(s, busca="escritorio")[0]
    assert m["pedido_numero"] == "CT-09011"


def test_email_sem_dono_nao_vira_sugestao_e_as_antigas_sao_recusadas(sessao_real, monkeypatch):
    """Ele concordou: as 15-20 sugestões por dia de "e-mail sem dono" saem; o
    e-mail continua na caixa (filtro Sem dono)."""
    from app.apps.erp.core import agente_dp
    from app.apps.erp.core.comum import email_entrada as ee
    s = sessao_real
    s.execute(text("""INSERT INTO dp_agente_sugestoes (rotina, alvo_tipo, alvo_id, acao, explicacao, situacao)
                      VALUES ('caixa', 'email', 1, 'email_sem_dono', 'antiga', 'ABERTA')"""))
    s.execute(text("INSERT INTO dp_agente_rotinas (chave, modo) VALUES ('caixa','FAZ') "
                   "ON CONFLICT (chave) DO UPDATE SET modo = 'FAZ'"))
    caixa = CaixaFalsa({b"51": _msg("<promo2@loja>", "Oferta imperdível", "compre")})
    monkeypatch.setattr(ee, "configuracao", lambda s_: {"usavel": True})
    monkeypatch.setattr(ee, "_conectar", lambda s_: caixa)
    ee._COLUNA_CORPO.clear()
    agente_dp.rodar_caixa(s, None)
    assert s.execute(text("SELECT count(*) FROM dp_agente_sugestoes WHERE acao = 'email_sem_dono' "
                          "AND situacao = 'ABERTA'")).scalar() == 0
    assert b"51" not in caixa.lidas, "o e-mail continua não lido para o DP"


def test_responder_a_contabilidade_de_dentro_da_sdp(sessao_real, monkeypatch):
    """02/12/2026 — ele: *"esse e-mail que ela solicitou dúvida, eu queria
    responder ele a partir da plataforma (…) tem que estar gravada dentre os
    e-mails enviados (…) e ela responderia aqui nele de novo."* E o agente não
    cobra enquanto a vez é nossa."""
    import datetime as dt
    from types import SimpleNamespace
    from app.apps.erp.core import contabilidade as svc_ct
    from app.apps.erp.core.comum import email as svc_email, email_sistema
    s = sessao_real
    ontem = dt.date.today() - dt.timedelta(days=1)
    pid = s.execute(text("""
        INSERT INTO dp_pedidos (numero, template, situacao, assunto, corpo, prazo, para)
        VALUES ('CT-09002', 'ASSINATURA_CTPS', 'ENVIADO', 'Admissão — FULANO [CT-09002]',
                'pedido', :pz, ARRAY['contabilidade@escritorio.com']) RETURNING id"""),
        {"pz": ontem}).scalar()
    mid = s.execute(text("""
        INSERT INTO email_entrada_mensagens (message_id, de, assunto, corpo, pedido_id,
                                             recebido_em, situacao)
        VALUES ('<duvida@escritorio>', 'Contabilidade <contabilidade@escritorio.com>',
                'Re: Admissão — FULANO [CT-09002]', 'Qual o horário de trabalho?', :p,
                now(), 'CASADA') RETURNING id"""), {"p": pid}).scalar()
    # a última mensagem é dela: a vez é nossa, e o agente não cobra
    assert svc_ct.a_vez_e_nossa(s, pid)
    enviados = []

    def enviar(s_, **kw):
        enviados.append(kw)
        r = SimpleNamespace(situacao="ENVIADO", erro=None, copia_nos_enviados="Enviados")
        s_.execute(text("""INSERT INTO envios_email (empresa_id, entidade_tipo, entidade_id,
                           para, assunto, corpo, situacao, criado_em)
                           VALUES (NULL, 'dp_pedido', :p, ARRAY['x@y.com'], 'a', 'b',
                                   'ENVIADO', now() + interval '1 second')"""), {"p": pid})
        return r
    monkeypatch.setattr(svc_email, "enviar", enviar)
    monkeypatch.setattr(email_sistema, "conta", lambda s_, area: object())
    r = svc_ct.responder(s, pid, mid, "Das 7h às 17h.", None)
    assert r["enviado"]
    kw = enviados[0]
    assert kw["para"] == ["contabilidade@escritorio.com"]
    assert kw["em_resposta_a"] == "<duvida@escritorio>"
    assert kw["guardar_nos_enviados"] is True
    assert kw["assunto"].startswith("Re: ") and "[CT-09002]" in kw["assunto"]
    assert kw["corpo"].startswith("Das 7h às 17h.") and "> Qual o horário" in kw["corpo"]
    prazo = s.execute(text("SELECT prazo FROM dp_pedidos WHERE id = :p"), {"p": pid}).scalar()
    assert prazo > dt.date.today(), "o prazo dela recomeça"
    assert not svc_ct.a_vez_e_nossa(s, pid)
    with pytest.raises(Exception):
        svc_ct.responder(s, pid, mid, "   ", None)


def test_a_resposta_que_alguem_JA_ABRIU_no_webmail_tambem_e_lida(sessao_real, monkeypatch):
    """31/12/2026 — a busca pedia só as não lidas: a resposta da contabilidade aberta por alguém do DP antes da
    rodada sumia para o agente, sem erro. O dono: *"o agente tem que ler o e-mail mesmo que esteja lido (…)
    saber o que é que ele leu, o que é que ele não leu, e descarta."*"""
    from app.apps.erp.core.comum import email_entrada as ee
    s = sessao_real
    pid = s.execute(text("INSERT INTO dp_pedidos (numero, template, situacao) "
                         "VALUES ('CT-09007', 'DEPENDENTE', 'ENVIADO') RETURNING id")).scalar()
    caixa = CaixaFalsa({
        b"71": _msg("<ja-aberta@escritorio>", "Re: [CT-09007] Dependente — FULANO", "Segue o retorno."),
        b"72": _msg("<lida-sem-dono@loja>", "Boletim", "nada a ver"),
    })
    caixa.lidas = {b"71", b"72"}              # o DP abriu as duas no webmail antes da rodada
    monkeypatch.setattr(ee, "configuracao", lambda s_: {"usavel": True})
    monkeypatch.setattr(ee, "_conectar", lambda s_: caixa)
    ee._COLUNA_CORPO.clear()
    r = ee.rodada(s, None, gravar=True)
    assert r["olhou"] == 2, "lida ou não, o agente olha"
    assert s.execute(text("SELECT count(*) FROM email_entrada_mensagens WHERE pedido_id = :p"),
                     {"p": pid}).scalar() == 1, "a resposta já aberta chegou ao pedido"
    assert caixa.movidas == {b"71": "INBOX.Agente"}
    # o que ele já processou é descartado na rodada seguinte — casado ou não
    assert ee.rodada(s, None, gravar=True)["olhou"] == 0


def test_a_recuperacao_de_90_dias_roda_uma_vez_e_depois_volta_aos_30(sessao_real, monkeypatch):
    """31/12/2026: pedido do dono — ler 90 dias uma vez, para recuperar as respostas que se perderam."""
    from app.apps.erp.core.comum import email_entrada as ee
    s = sessao_real
    caixa = CaixaFalsa({b"81": _msg("<antiga@escritorio>", "Boletim antigo", "x")})
    desde = []
    original = caixa.uid

    def uid(cmd, *args):
        if cmd.upper() == "SEARCH":
            desde.append(args[-1])
        return original(cmd, *args)
    caixa.uid = uid
    monkeypatch.setattr(ee, "configuracao", lambda s_: {"usavel": True})
    monkeypatch.setattr(ee, "_conectar", lambda s_: caixa)
    ee._COLUNA_CORPO.clear()
    assert ee.rodada(s, None, gravar=True)["janela_dias"] == 90      # olhou e processou a antiga
    r = ee.rodada(s, None, gravar=True)                                # nada novo na janela: marca feita
    assert r["janela_dias"] == 90 and r.get("recuperacao_concluida")
    s.flush()
    assert ee.rodada(s, None, gravar=True)["janela_dias"] == 30
    assert ee.rodada(s, None, gravar=False)["janela_dias"] == 30       # simular nunca dispara a recuperação
