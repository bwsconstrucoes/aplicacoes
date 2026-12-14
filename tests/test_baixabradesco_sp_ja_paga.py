# -*- coding: utf-8 -*-
"""Pagamento gravado na SP ERRADA — o caso de 07/12/2026.

O dono mandou as duas linhas da planilha, e elas contam a história inteira.
Duas solicitações do MESMO credor, do MESMO valor (R$ 1.369,00), com a MESMA
conta de saída, pagas em datas diferentes:

| SP         | Solicitação | Status Pgt | Data do Pagamento | Comprovante      |
|------------|-------------|------------|-------------------|------------------|
| a do dia 1 | 01/12       | **Pago**   | **07/12** (errada)| o do dia 01      |
| a do dia 7 | 07/12       | **Pagar**  | vazia             | nenhum           |

A do dia 1 baixou certo em 01/12. Quando o comprovante do dia 7 chegou, o robô
gravou o pagamento **na SP do dia 1** — que já estava paga —, trocou a data dela
para 07/12 e reaproveitou o link do comprovante antigo (por isso nem apareceu
arquivo novo). A SP do dia 7 ficou em aberto: dinheiro fora do banco, sem
registro em lugar nenhum. E o reenvio do comprovante passou a ser barrado como
"já baixado", porque a impressão digital dele tinha sido registrada na SP errada.

**POR QUE PASSOU.** Pix não traz o número da SP — conferido nos dois
comprovantes reais: o campo vem vazio. Então o primeiro casador a rodar é o
`match_valor_conta_tipo`, contra a aba SPsAgendar, e ele compara valor, tipo e
conta — **sem olhar o Status Pgt**. Nem poderia: a query que alimenta a
SPsAgendar não traz a coluna O, então o registro chega com o status em branco.
Uma SP já paga, ainda listada ali, era candidata como qualquer outra. O casador
seguinte exige "Pagar" + "agendado" e teria achado a SP certa — mas nunca
rodou, porque o primeiro já tinha "resolvido".

E o desempate que existia não ajudava: ele procura o NOME DO CREDOR dentro do
comprovante, e aqui as duas SPs são do mesmo credor.

As duas travas deste arquivo:

1. **Candidata que não está aberta é descartada** (`matcher._so_as_abertas`).
   O índice operacional só tem as SPs em "Pagar" com agendamento reconhecido;
   quem não está nele está fechada, e baixa não entra em SP fechada.
2. **SP que já tem comprovante não recebe outro** (no `core`). Se a SP escolhida
   já tem um comprovante DIFERENTE registrado, a baixa não acontece: fica
   pendente, com o motivo escrito.

Os dados abaixo são fictícios — valor, credor, conta e números de SP trocados,
mantendo o formato.
"""
import pytest

from app.apps.baixabradesco.matcher import match_receipt, _so_as_abertas
from app.apps.baixabradesco.models import ExtractedReceipt, SpRecord

VALOR = '1.369,00'
CREDOR = 'AUTO POSTO EXEMPLO LTDA'
CONTA = '99999-9'
SP_PAGA = '1000000001'      # a do dia 01, já paga
SP_ABERTA = '1000000002'    # a do dia 07, esperando


def _sp(sp_id, status_pgt='Pagar', agendado='Agendado', valor=VALOR):
    """Como a SPsBD/aba enxuta entregam. A SPsAgendar NÃO traz Status Pgt —
    é o detalhe que criou o defeito, e os testes abaixo reproduzem isso."""
    return SpRecord(row_number=0, id=sp_id, nome_credor=CREDOR,
                    valor_total=valor, tipo_pagamento='Pix',
                    conta_pagamento=CONTA, status_pgt=status_pgt,
                    status_agendamento=agendado)


def _sp_agendar(sp_id, valor=VALOR):
    """Como a SPsAgendar entrega de verdade: SEM o Status Pgt."""
    return SpRecord(row_number=0, id=sp_id, nome_credor=CREDOR,
                    valor_total=valor, tipo_pagamento='Pix',
                    conta_pagamento=CONTA, status_pgt='',
                    status_agendamento='Agendado')


def _comprovante(data='07/12/2026', fingerprint='fpB:1'):
    return ExtractedReceipt(
        filename='sicredi.pdf', page=1, tipo_comprovante='pix',
        id_pipefy='',                 # Pix NÃO traz o número da SP
        valor_pago=VALOR, data_pagamento=data,
        forma_pagamento='Pix', agencia_origem='2205', conta_origem=CONTA,
        nome_recebedor=CREDOR, fingerprint=fingerprint,
        text=f'Pix {VALOR} {CREDOR} {data}',
    )


# =====================================================================
# 1. A trava: candidata fechada sai
# =====================================================================

def test_sp_fora_do_indice_e_descartada():
    """O índice só tem as abertas. Quem não está nele está paga ou sem
    agendamento — e baixa não entra em SP fechada."""
    indice = {SP_ABERTA: _sp(SP_ABERTA)}
    cands = [_sp_agendar(SP_PAGA), _sp_agendar(SP_ABERTA)]

    sobrou = _so_as_abertas(cands, indice)

    assert [c.id for c in sobrou] == [SP_ABERTA]


def test_indice_vazio_NAO_filtra_nada():
    """Aba enxuta renomeada, apagada ou com fórmula quebrada: sem a lista das
    abertas não há como saber quem está fechada. Barrar tudo pararia a baixa
    inteira por causa de uma aba — vale o comportamento antigo."""
    cands = [_sp_agendar(SP_PAGA), _sp_agendar(SP_ABERTA)]
    assert _so_as_abertas(cands, {}) == cands


def test_sem_candidata_nao_quebra():
    assert _so_as_abertas([], {SP_ABERTA: _sp(SP_ABERTA)}) == []


# =====================================================================
# 2. O caso do dono, de ponta a ponta no casador
# =====================================================================

def test_o_comprovante_vai_para_a_SP_ABERTA_e_nao_para_a_paga():
    """É o defeito que gerou isto: a SPsAgendar ainda lista a SP já paga, e ela
    chega aqui com o status em branco."""
    agendar = [_sp_agendar(SP_PAGA)]          # a paga continua listada
    indice = {SP_ABERTA: _sp(SP_ABERTA)}      # só a aberta está no índice

    r = match_receipt(_comprovante(), indice, agendar)

    assert r.status == 'localizado'
    assert r.id == SP_ABERTA, 'gravou na SP já paga de novo'


def test_se_a_unica_candidata_esta_paga_NAO_baixa_nada():
    """Melhor ficar pendente e avisar do que marcar pagamento em SP paga."""
    agendar = [_sp_agendar(SP_PAGA)]
    indice = {}                                # nenhuma aberta com esse valor
    indice_com_outra = {'7777777': _sp('7777777', valor='99,00')}

    r = match_receipt(_comprovante(), indice_com_outra, agendar)

    assert r.status == 'nao_localizado'
    assert r.id == ''


def test_duas_abertas_iguais_continuam_PENDENTES_em_vez_de_chute():
    """Sem o número da SP no comprovante, duas SPs do mesmo credor e do mesmo
    valor são indistinguíveis. Parar é o certo: chutar é como o dinheiro vai
    para o lugar errado."""
    agendar = [_sp_agendar(SP_PAGA), _sp_agendar(SP_ABERTA)]
    indice = {SP_PAGA: _sp(SP_PAGA), SP_ABERTA: _sp(SP_ABERTA)}

    r = match_receipt(_comprovante(), indice, agendar)

    assert r.status == 'pendente_validacao'
    assert len(r.candidatos) == 2


def test_com_o_numero_da_SP_no_comprovante_nada_disso_importa():
    """Boleto do Sicredi traz o número. A trava não pode estorvar esse caminho."""
    rec = _comprovante()
    rec.id_pipefy = SP_ABERTA
    r = match_receipt(rec, {SP_ABERTA: _sp(SP_ABERTA)}, [])
    assert r.status == 'localizado' and r.id == SP_ABERTA


# =====================================================================
# 3. A segunda trava: SP que já tem comprovante
# =====================================================================

def _plano_do_lote(monkeypatch, fingerprints, agendar, indice, fingerprint_novo):
    """Roda o trecho de análise do lote e devolve o match da única página."""
    from app.apps.baixabradesco import core

    monkeypatch.setattr(core, 'get_gc', lambda: object())
    monkeypatch.setattr(core, 'load_spsagendar', lambda gc=None: agendar)
    monkeypatch.setattr(core, 'load_base_bancos', lambda gc=None: [])
    monkeypatch.setattr(core, 'load_fingerprints_processados', lambda gc=None: fingerprints)
    monkeypatch.setattr(core, 'load_baixabradesco_values', lambda gc=None: [['ID']])
    monkeypatch.setattr(core, 'load_spsbd_operacional',
                        lambda gc=None, values=None, linha_vem_da_coluna_ac=False: indice)
    monkeypatch.setattr(core, 'load_attachment_bytes', lambda att: b'%PDF-1.4')
    monkeypatch.setattr(core, 'extract_pdf_pages', lambda b: [(1, 'texto do pix')])
    monkeypatch.setattr(core, 'fingerprint_bytes', lambda dados, nome='': fingerprint_novo)
    monkeypatch.setattr(core, 'parse_bradesco_text',
                        lambda **kw: _comprovante(fingerprint=kw.get('fingerprint', '')))
    monkeypatch.setattr(core, 'is_sicredi', lambda texto: False)
    monkeypatch.setattr(core, '_drenar_fila', lambda payload: {'ok': True})
    monkeypatch.setattr(core, 'enviar_aviso', lambda r, p: {'ok': None})
    monkeypatch.setattr(core, 'enviar_relatorio', lambda r, p: {'ok': None})

    return core._processar_lote({
        'modo_teste': False,
        'attachments': [{'filename': 'sicredi.pdf', 'base64': 'JVBERi0x'}],
        'opcoes': {'executar_omie': False, 'atualizar_spsbd': False,
                   'atualizar_pipefy': False, 'enviar_whatsapp': False,
                   'salvar_comprovante': False},
    })


def test_sp_que_ja_tem_comprovante_nao_recebe_outro(monkeypatch):
    """A trava que fecha o caso: mesmo que o casador erre, a baixa não entra
    numa SP que já tem outro comprovante pendurado nela."""
    r = _plano_do_lote(
        monkeypatch,
        fingerprints={'fpA:1': SP_ABERTA},        # a SP já baixou com OUTRO papel
        agendar=[_sp_agendar(SP_ABERTA)],
        indice={SP_ABERTA: _sp(SP_ABERTA)},
        fingerprint_novo='fpB',
    )

    plano = r['planos'][0]
    assert plano['pode_executar'] is False
    assert 'JÁ TEM outro comprovante' in plano['match']['motivo']
    assert 'outra SP do mesmo' in plano['match']['motivo']


def test_o_MESMO_comprovante_reenviado_continua_passando(monkeypatch):
    """É o caminho da "baixa pela metade": mesma impressão digital, a baixa
    precisa poder terminar o que faltou."""
    r = _plano_do_lote(
        monkeypatch,
        fingerprints={'fpB:1': SP_ABERTA},        # a MESMA impressão digital
        agendar=[_sp_agendar(SP_ABERTA)],
        indice={SP_ABERTA: _sp(SP_ABERTA)},
        fingerprint_novo='fpB',
    )

    plano = r['planos'][0]
    assert plano['match']['id'] == SP_ABERTA
    assert 'JÁ TEM outro comprovante' not in (plano['match']['motivo'] or '')


def test_sp_sem_comprovante_nenhum_baixa_normal(monkeypatch):
    r = _plano_do_lote(
        monkeypatch,
        fingerprints={},
        agendar=[_sp_agendar(SP_ABERTA)],
        indice={SP_ABERTA: _sp(SP_ABERTA)},
        fingerprint_novo='fpB',
    )
    plano = r['planos'][0]
    assert plano['match']['status'] == 'localizado'
    assert plano['match']['id'] == SP_ABERTA


def test_o_desempate_por_lote_NAO_desfaz_a_trava(monkeypatch):
    """⚠️ Pegadinha achada escrevendo estes testes: o desempate por lote roda
    DEPOIS da trava e pega os pendentes que têm lista de candidatos — podendo
    devolvê-los a "localizado" e refazer exatamente o estrago. A recusa sai sem
    lista de candidatos de propósito, e é isto que este teste trava."""
    r = _plano_do_lote(
        monkeypatch,
        fingerprints={'fpA:1': SP_ABERTA},
        agendar=[_sp_agendar(SP_ABERTA)],
        indice={SP_ABERTA: _sp(SP_ABERTA)},
        fingerprint_novo='fpB',
    )

    plano = r['planos'][0]
    assert plano['match']['status'] == 'pendente_validacao'
    assert plano['match']['candidatos'] == []
    assert plano['pode_executar'] is False
    assert 'JÁ TEM outro comprovante' in plano['match']['motivo']
