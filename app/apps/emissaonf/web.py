# -*- coding: utf-8 -*-
"""
Blueprint Flask da emissão de NFS-e (Eusébio/CE) — substitui o app Streamlit.
Página HTML com espelho + discriminação editável + botão "Confirmar e Emitir".

Registrado em app/main.py com url_prefix="/emissao". Link no card do Pipefy:
    https://SEU-DOMINIO/emissao?card_id={{card_id}}&token=SEU_EMISSAO_NF_TOKEN

Os módulos do emissaonf são scripts planos (import worker, import validacao...),
então injetamos a pasta no sys.path para que os imports funcionem dentro do Flask,
sem depender da pasta de trabalho.
"""
from __future__ import annotations
import os
import datetime
import sys
import io
import uuid
import html
import contextlib
import threading

# permite os imports planos dos módulos desta pasta (worker, validacao, etc.)
_DIR = os.path.dirname(os.path.abspath(__file__))
if _DIR not in sys.path:
    sys.path.insert(0, _DIR)

from flask import Blueprint, request, redirect, url_for, Response

import worker as _worker
import validacao as _val
import preview as _preview
import montar_dps as _dps
import emitir_dps as _edps
import concluir as _concluir
import declaracoes as _decl
import substituicao as _sub
import omie
import pipefy as _pipefy
import notas_bws as _notas
import base_faturamento as _bfat
import omie_conferencia as _ocf
import tributacao as _trib
import conferir_emitido as _conf
from decimal import Decimal
import completar_imediato as _compl

bp = Blueprint("emissao", __name__)

_LOCK = threading.Lock()
_EMITINDO: set[str] = set()
_RESULTADOS: dict[str, dict] = {}
_NAC_LOCK = threading.Lock()


def _token_ok() -> bool:
    esperado = os.getenv("EMISSAO_NF_TOKEN") or os.getenv("EMISSAO_TOKEN") or ""
    if not esperado:
        return True                       # sem token configurado (dev) -> livre
    return request.values.get("token", "") == esperado


# Nomes já vistos para o token de integração da prefeitura. Ele é gerado no
# portal do município (Configurações › APIs de Integração) e **não é** o
# EMISSAO_NF_TOKEN, que protege o link desta tela — são coisas diferentes, e
# confundir os dois custou tempo em 07/10/2026.
NOMES_TOKEN_PREFEITURA = ["EL_NFSE_TOKEN", "EL_TOKEN", "NFSE_TOKEN",
                          "TOKEN_PREFEITURA", "TOKEN_NFSE", "EMISSAO_NF_EL_TOKEN"]


def _token_prefeitura(cred: dict) -> str:
    """Token de integração da prefeitura (autentica o canal da emissão).

    Procura por vários nomes, de propósito: o token é anterior a este código
    (o script de consulta crua já o usava) e pode estar na planilha com outro
    rótulo. A variável de ambiente ganha da planilha — padrão do módulo.
    """
    for nome in NOMES_TOKEN_PREFEITURA:
        v = (os.getenv(nome) or "").strip()
        if v:
            return v
    for nome in NOMES_TOKEN_PREFEITURA:
        v = str(cred.get(nome) or "").strip()
        if v:
            return v
    return ""


def _producao_permitida() -> bool:
    """Se EMISSAO_NF_AMBIENTE for HOMOLOGACAO, nem o botão de emitir de verdade
    manda nota real. É a trava para ensaiar sem medo de um clique errado."""
    return (os.getenv("EMISSAO_NF_AMBIENTE", "PRODUCAO") or "").strip().upper() != "HOMOLOGACAO"




def _diag_cert() -> str:
    """Diz exatamente por que o certificado não carregou (env, base64, senha, .p12)."""
    import base64 as _b64
    b64 = os.getenv("EMISSAO_NF_CERTIFICADO_P12_BASE64") or os.getenv("CERTIFICADO_P12_BASE64") or ""
    senha = (os.getenv("EMISSAO_NF_CERTIFICADO_SENHA") or os.getenv("CERTIFICADO_SENHA")
             or os.getenv("SENHA_CERTIFICADO") or os.getenv("CERT_SENHA") or "")
    if not b64:
        return "a env EMISSAO_NF_CERTIFICADO_P12_BASE64 não está definida (ou veio vazia) no serviço."
    if not senha:
        return "a env EMISSAO_NF_CERTIFICADO_SENHA não está definida no serviço."
    try:
        raw = _b64.b64decode(b64)
    except Exception as e:
        return f"o base64 do certificado é inválido ({e}). Refaça a cópia com Set-Clipboard."
    if len(raw) < 200:
        return (f"o base64 decodifica para apenas {len(raw)} bytes — provavelmente foi truncado "
                f"na cópia. Refaça com Set-Clipboard e cole de novo.")
    try:
        from cryptography.hazmat.primitives.serialization import pkcs12
        pkcs12.load_key_and_certificates(raw, senha.encode("utf-8"))
        return ("certificado e senha carregam OK isoladamente — se a página ainda diz 'não assinado', "
                "o código deployado pode estar desatualizado (confirme o push de el_nfse_abrasf.py/credenciais.py).")
    except Exception as e:
        return (f"falha ao abrir o .p12 com a senha: {type(e).__name__}: {e}. "
                f"Quase sempre é senha incorreta ou .p12 truncado.")


# --------------------------------------------------------------------------- #
# Rotas
# --------------------------------------------------------------------------- #
def _so_num(v) -> str:
    """Só os dígitos do número da nota (robusto a '3.076'/'3076,00' do Pipefy)."""
    return "".join(c for c in str(v or "") if c.isdigit())


def _parse_valor_br(v):
    """Normaliza um valor digitado ('283.340,50', '300000', '300000.50') para 'NNNN.NN'.
    Retorna None se vazio/ inválido."""
    s = str(v or "").strip().replace("R$", "").replace(" ", "")
    if not s:
        return None
    if "," in s:                       # formato BR: ponto = milhar, vírgula = decimal
        s = s.replace(".", "").replace(",", ".")
    try:
        return f"{Decimal(s):.2f}"
    except Exception:
        return None


# Contas p/ Pagamento (vão na discriminação). Mesmas opções do campo do Pipefy;
# servem para suprir o campo numa substituição, em que o card não o traz mais.
CONTAS_PAGAMENTO = [
    "Bradesco - Agência: 624-6 - Conta Corrente: 7011-4",
    "Bradesco - Agência: 624-6 - Conta Corrente: 49211-6",
    "Bradesco - Agência: 624-6 - Conta Corrente: 22069-8",
    "Bradesco - Agência: 624-6 - Conta Corrente: 50302-9",
    "Bradesco - Agência: 624-6 - Conta Corrente: 50024-0",
    "Banco do Brasil - Agência: 3515-7 - Conta Corrente: 22970-9",
    "Banco do Nordeste - Agência: 313 - Conta Corrente: 168-5",
    "Caixa Econômica - Agência: 1977 - Conta Corrente: 2625-5 - Op. 003",
    "Banco Sicredi (748) - Agência: 2301 - Conta Corrente: 30008-0",
]


def _efeitos_substituicao(ctx, nota_sub, numero, buf, regravar_retencoes=False):
    """Efeitos internos da substituição (a nova nota JÁ foi concluída): cancela a
    nota antiga no card (slot Válida->Cancelada), marca CANCELADA na planilha 'Notas BWS'
    e ajusta o título no Omie. O Omie é feito numa ÚNICA chamada (remove o nº antigo +
    adiciona o novo), evitando a trava de registro do Omie.

    Devolve um dict com a mensagem E o resultado de cada um dos três passos
    (`ok_card`, `ok_planilha`, `ok_omie`). **Os flags existem para que a tela
    possa gritar**: em 09/11/2026 o cancelamento não aconteceu e a mensagem
    ficou no meio do log, que ninguém lê linha por linha — o dono descobriu
    olhando a planilha e cancelou à mão.
    """
    info = {"numero_antigo": nota_sub, "card": "", "planilha": "", "omie": "",
            "ok_card": False, "ok_planilha": False, "ok_omie": False}
    try:
        tk = ctx["cred"]["PIPEFY_TOKEN"]
        rc = _sub.cancelar_no_card(ctx["card"], nota_sub, tk, novo_numero=numero)
        info["card"] = rc["msg"]
        info["ok_card"] = bool(rc.get("ok"))
        buf.write(f"\n>>> SUBSTITUIÇÃO (card): {rc['msg']}")
    except Exception as e:
        info["card"] = f"ERRO ao cancelar no card: {type(e).__name__}: {e}"
        buf.write(f"\n>>> SUBSTITUIÇÃO (card) ERRO: {e}")
    try:
        ws_notas = _worker.abrir_aba(ctx["gc"].open_by_key(_worker.ID_PROC), _worker.ABA_NOTAS)
        rp = _sub.cancelar_na_planilha(ws_notas, nota_sub, novo_numero=numero)
        info["planilha"] = rp["msg"]
        info["ok_planilha"] = bool(rp.get("ok"))
        buf.write(f"\n>>> SUBSTITUIÇÃO (planilha): {rp['msg']}")
    except Exception as e:
        info["planilha"] = f"ERRO ao marcar na planilha: {type(e).__name__}: {e}"
        buf.write(f"\n>>> SUBSTITUIÇÃO (planilha) ERRO: {e}")
    try:
        integracao = ctx["card"].get("omie_integracao", "")
        if not integracao:
            info["omie"] = "card sem omie_integracao — nada a ajustar no Omie"
            info["ok_omie"] = True
        else:
            # Sobrou outra nota VÁLIDA na medição (fora a que está saindo de cena)?
            # Se sobrou, as retenções do título já são as da medição integral,
            # gravadas pela primeira nota — só o número muda. Se não sobrou, a nota
            # nova passa a ser a primeira válida e as retenções têm de ser
            # REGRAVADAS, senão o título fica com as da nota que saiu.
            outras = [x for x in _val.slots_preenchidos(ctx["card"],
                                                        ignorar_numero=nota_sub)
                      if x["valida"]]
            if regravar_retencoes and not outras:
                card, obra = ctx["card"], ctx["obra"]
                r_int = _trib.calcular(card["valor_medicao"],
                                       _trib.parse_categoria(obra.tributacao),
                                       aliquota_iss=obra.aliquota_iss,
                                       bdi_diferenciado=card["bdi"], iss_retido=True,
                                       overrides=_trib.overrides_do_card(card))
                _, doc_omie = omie.alterar_retencoes(ctx["cred"], integracao, r_int,
                                                     omie.numero_curto(numero),
                                                     remover=omie.numero_curto(nota_sub))
                info["omie"] = (f"nº {nota_sub} → {numero} e retenções REGRAVADAS pela "
                                f"medição integral (R$ {_val.brl(r_int.valor_total)}); "
                                f"documento agora: {doc_omie or '(vazio)'}")
            else:
                _, doc_omie = omie.substituir_numero(ctx["cred"], integracao,
                                                     omie.numero_curto(nota_sub),
                                                     omie.numero_curto(numero))
                info["omie"] = (f"nº {nota_sub} → {numero} no título (documento agora: "
                                f"{doc_omie or '(vazio)'})")
                if not regravar_retencoes:
                    info["omie"] += (" — as RETENÇÕES do título não foram mexidas, "
                                     "continuam as da nota antiga; se o valor mudou, "
                                     "acerte em 'Tributos no Omie'")
                elif outras:
                    info["omie"] += (f" — retenções mantidas: ainda há "
                                     f"{len(outras)} nota(s) válida(s) na medição, e "
                                     f"elas já são as da medição integral")
            info["ok_omie"] = True
        buf.write(f"\n>>> SUBSTITUIÇÃO (Omie): {info['omie']}")
    except Exception as e:
        info["omie"] = f"ERRO no Omie: {type(e).__name__}: {e}"
        buf.write(f"\n>>> SUBSTITUIÇÃO (Omie) ERRO: {e}")
    return info


def _painel_substituicao(info) -> str:
    """O resultado da substituição em destaque no topo da página de recuperação.

    Sem isto o aviso de "não achei a nota antiga" vira uma linha no meio do log.
    Verde quando os três passos deram certo; vermelho com o que FALTA FAZER À MÃO
    quando algum falhou."""
    if not info:
        return ""
    passos = []
    if "prefeitura" in info:
        # o cancelamento fiscal, quando foi o sistema que o fez. Vem primeiro na
        # lista porque é o único passo que não se desfaz.
        passos.append(("Prefeitura (cancelamento fiscal)", info.get("ok_prefeitura"),
                       info.get("prefeitura")))
    passos += [("Slot do card (Pipefy)", info.get("ok_card"), info.get("card")),
               ("Planilha 'Notas BWS'", info.get("ok_planilha"), info.get("planilha")),
               ("Título no Omie", info.get("ok_omie"), info.get("omie"))]
    linhas = "".join(
        f"<li>{'✅' if ok else '❌'} <b>{html.escape(nome)}</b>: {html.escape(str(msg or '(sem retorno)'))}</li>"
        for nome, ok, msg in passos)
    falhou = [nome for nome, ok, _ in passos if not ok]
    if falhou:
        cabeca = (f"<div class='err'><b>⚠️ A nota antiga nº "
                  f"{html.escape(str(info.get('numero_antigo') or ''))} NÃO foi cancelada "
                  f"em: {html.escape(', '.join(falhou))}.</b><br>"
                  "Isso precisa da sua mão — confira o número da nota substituída e "
                  "repita a recuperação, ou marque o que falta direto no card / na "
                  "planilha / no título do Omie.</div>")
    else:
        cabeca = (f"<div class='ok'>Nota nº "
                  f"{html.escape(str(info.get('numero_antigo') or ''))} cancelada em "
                  f"{len(passos)} lugares: "
                  + ", ".join(nome for nome, _ok, _m in passos) + ".</div>")
    titulo = "Cancelamento" if "prefeitura" in info else "Substituição"
    return cabeca + f"<div class='card'><b>{titulo}</b><ul>{linhas}</ul></div>"


@bp.route("/", methods=["GET"])
def pagina():
    if not _token_ok():
        return Response(_pagina_erro("Acesso não autorizado — link inválido ou sem token."),
                        status=403, mimetype="text/html")
    card_id = (request.args.get("card_id") or "").strip()
    token = request.args.get("token", "")
    nota_sub = _so_num(request.args.get("nota_substituida") or request.args.get("notasubstituida"))
    if not card_id:
        return Response(_pagina_pedir_card(token), mimetype="text/html")
    # overrides (só valem em substituição): tipo de medição e valor maior/igual
    tm_over = (request.args.get("tipo_medicao") or "").strip() if nota_sub else ""
    val_over = _parse_valor_br(request.args.get("valor")) if nota_sub else None
    serie_sub = (request.args.get("serie_sub") or "1").strip() if nota_sub else ""
    try:
        ctx = _worker.preparar(card_id, tipo_medicao_override=(tm_over or None),
                               valor_override=val_over, nota_substituida=(nota_sub or None))
    except Exception as e:
        return Response(_pagina_erro(f"Erro ao carregar o card {card_id}: "
                                     f"{type(e).__name__}: {e}"), mimetype="text/html")
    return Response(_render_pagina(ctx, card_id, token, nota_sub,
                                   tm_over=tm_over, val_over=val_over, serie_sub=serie_sub),
                    mimetype="text/html")


def _caso_da_nota_que_sai(card_id, nota_sub, val_over=None) -> dict:
    """Decide, pelos VALORES, o que precisa acontecer no portal com a nota antiga.

    Devolve `{"caso", "antiga", "nova", "motivo"}`, com `caso` em
    `cancelamento` / `substituicao` / `indefinido`.

    ⚠️ **A diferença entre os dois existe SÓ no sistema da prefeitura** — foi o
    dono quem disse, em 17/11/2026, e é o desenho certo:

        "para o pipe e para o homem não importa se é substituição ou se é
         cancelamento. E nem para a planilha. A gente utiliza a mesma
         nomenclatura que a gente vem utilizando, faz o mesmo procedimento dos
         slots do pipe. O procedimento diferenciado fica só no sistema da
         prefeitura."

    Aqui dentro, nos dois casos: o slot vira Cancelada, a linha da planilha ganha
    CANCELADA, o número sai do título do Omie e o teto da medição libera. O que
    muda é UMA frase: qual botão do portal ele aperta.

    `indefinido` é quando não deu para ler os valores (Pipefy fora, nota fora dos
    slots). Aí os dois caminhos são oferecidos e quem escolhe é ele — nunca se
    chuta um.
    """
    fora = {"caso": "indefinido", "antiga": None, "nova": None, "motivo": ""}
    try:
        card, _cred = _so_o_card(card_id)
    except Exception as e:
        fora["motivo"] = f"não consegui ler o card ({type(e).__name__})"
        return fora
    antiga = None
    for slot in _val.slots_preenchidos(card):
        if _sub._chave_numero(slot["numero"]) == _sub._chave_numero(nota_sub):
            antiga = Decimal(str(slot["valor"]))
            break
    if antiga is None:
        fora["motivo"] = f"a NF {nota_sub} não está em nenhum dos slots A–E deste card"
        return fora
    if val_over:
        nova = Decimal(str(val_over))
    else:
        texto, _aj = _worker.valor_base_substituicao(card, nota_sub)
        nova = Decimal(texto) if texto else _val._dec_norm(card.get("valor_medicao"))
    caso = "cancelamento" if nova < antiga else "substituicao"
    return {"caso": caso, "antiga": antiga, "nova": nova, "motivo": "",
            "card": card}


def _pagina_portal_primeiro(caso, card_id, nota_sub, token, campos_form) -> str:
    """A ÚNICA pergunta do fluxo: o que fazer no portal com a nota antiga.

    Antes desta tela, quem preenchia "nota substituída" e clicava em Emitir
    recebia um texto explicando dois caminhos e tinha de navegar até outra tela à
    mão. O dono cobrou isso em 17/11/2026, com razão: *"o correto é a própria
    automação entender o que precisa ser feito e sugerir."*
    """
    n = html.escape(str(nota_sub))
    c = caso.get("caso")
    hidden = "".join(
        f"<input type='hidden' name='{html.escape(k)}' value='{html.escape(str(v))}'>"
        for k, v in campos_form.items())

    if c == "cancelamento":
        diag = (f"<div class='err'><b>Esta nota nova é de valor MENOR, então o caminho é "
                f"CANCELAR.</b><br>A NF {n} é de R$ {_val.brl(caso['antiga'])} e a nova "
                f"sai por R$ {_val.brl(caso['nova'])}. O município <b>não aceita "
                f"substituir por valor menor</b> — por isso cancelamento.</div>")
        recomendado = "cancelar"
    elif c == "substituicao":
        diag = (f"<div class='ok'><b>Esta nota nova é de valor igual ou maior, então dá "
                f"para SUBSTITUIR.</b><br>A NF {n} é de R$ {_val.brl(caso['antiga'])} e a "
                f"nova sai por R$ {_val.brl(caso['nova'])}.</div>")
        recomendado = "substituir"
    else:
        diag = (f"<div class='warn'><b>Não consegui conferir os valores</b>"
                f"{' — ' + html.escape(caso.get('motivo') or '') if caso.get('motivo') else ''}. "
                f"Escolha você: o município aceita <b>substituir</b> só por valor igual ou "
                f"maior; valor menor é <b>cancelamento</b>.</div>")
        recomendado = ""

    # O BDI diferenciado é o campo silencioso: vazio, não barra nada e faz as
    # retenções saírem a mais. Avisar ANTES do portal é mais barato que depois.
    avisos_card = ""
    if caso.get("card") is not None and _val._dec_norm(caso["card"].get("bdi")) <= 0:
        avisos_card = ("<div class='warn'>⚠️ O <b>Valor BDI Diferenciado</b> está vazio no "
                       "card (a conclusão da nota anterior apaga esse campo). Se esta "
                       "medição tem BDI diferenciado, preencha no Pipefy e recarregue a "
                       "tela de emissão <b>antes</b> de seguir: sem ele as bases de INSS e "
                       "ISS saem MAIORES e as retenções vão a mais, sem aviso. Se a "
                       "medição não tem BDI diferenciado, siga.</div>")

    def _radio(valor, rotulo, explica):
        marcado = " checked" if valor == recomendado else ""
        return (f"<label class='lbl' style='background:#f6f8fb;border:1px solid #e1e7ee;"
                f"border-radius:6px;padding:10px;display:block'>"
                f"<input type='radio' name='acao_portal' value='{valor}'{marcado}> "
                f"<b>{rotulo}</b><br><span class='sub'>{explica}</span></label>")

    # O tomador da nota NOVA, em destaque. ⚠️ Em dezembro/2026 uma nota saiu com o
    # CNPJ da BWS no lugar do do cliente — o tomador ficou sendo a própria empresa, e
    # o ISS foi cobrado pelo município errado. Mostrar de quem é a nota na tela da
    # confirmação é a última chance de pegar isso antes de emitir.
    tomador_box = ""
    if caso.get("card") is not None:
        _tc = caso["card"]
        tomador_box = (
            "<div class='card' style='margin-bottom:12px'><b>A nota NOVA sai para:</b>"
            f"<div style='font-size:16px;margin-top:6px'>"
            f"{html.escape(str(_tc.get('contratante') or '(sem nome no card)'))}</div>"
            f"<div class='sub'>CNPJ "
            f"{html.escape(str(_tc.get('cnpj_contratante') or '(vazio)'))} · obra "
            f"{html.escape(str(_tc.get('codigo_obra') or ''))} · medição "
            f"{html.escape(str(_tc.get('numero_medicao') or ''))}</div>"
            "<p class='sub' style='margin:8px 0 0'>Confira o CNPJ: é ele que decide qual "
            "município cobra o ISS. CNPJ errado aqui já custou imposto pago no município "
            "errado.</p></div>")

    # ---- o caso definido: um botão, e o sistema faz as duas pontas ----
    if c in ("cancelamento", "substituicao"):
        cancela = c == "cancelamento"
        como = ("<b>cancelo a NF %s na prefeitura</b> (evento de cancelamento) e "
                "emito a nota nova" % n if cancela else
                "<b>emito a nota nova já declarando que ela substitui a NF %s</b> — e a "
                "plataforma nacional cancela a antiga por conta dela" % n)
        # Os códigos são DIFERENTES nos dois mecanismos (o cancelamento usa 1/2/9, a
        # substituição 01..05/99), e quem escolhe o mecanismo é o rádio acima. Então
        # a tela manda os dois e o servidor usa o que casa com a ação escolhida —
        # mandar o código do outro mecanismo é recusa garantida da prefeitura.
        motivos = ("<option value='1' selected>Erro na emissão (dado errado na nota)</option>"
                   "<option value='2'>Serviço não prestado</option>"
                   "<option value='9'>Outros</option>")
        titulo = ("Cancelar a NF %s e emitir a nota nova" % n if cancela else
                  "Substituir a NF %s pela nota nova" % n)
        return _doc("Confirmar a troca da nota", f"""
      <h1>{titulo}</h1>
      <p class='sub'>Eu faço tudo, numa só vez: {como}. Depois marco a {n} como
      <b>Cancelada</b> no slot do card, escrevo CANCELADA na planilha e troco o número no
      título do Omie — e as retenções do título são regravadas quando for o caso.
      <b>Você não precisa abrir o portal da prefeitura.</b></p>
      {diag}
      {tomador_box}
      {avisos_card}
      <div class='err'><b>⚠️ Isto NÃO SE DESFAZ.</b> Nota fiscal que sai de cena não volta.
      Confira o número e os dois valores acima antes de confirmar — a nota errada aqui é o
      pior erro possível desta área.</div>
      <div class='card'>
        <form method='post' action='{url_for('.emitir')}'>
          {hidden}
          <input type='hidden' name='ja_fiz_no_portal' value='on'>
          <div style='background:#f6f8fb;border:1px solid #e1e7ee;border-radius:8px;padding:12px;margin-bottom:12px'>
            <div style='font-weight:bold;margin-bottom:8px'>Como tirar a NF {n} de cena?</div>
            <label class='lbl' style='margin:4px 0'>
              <input type='radio' name='acao_portal' value='substituir'{"" if cancela else " checked"}>
              <b>Substituir</b> (o normal){" — <span style='color:#a32118'>o município NÃO aceita por valor menor</span>" if cancela else ""}<br>
              <span class='sub'>A nota nova declara que substitui a {n}, e a plataforma
              cancela a antiga. É um envio só.</span></label>
            <label class='lbl' style='margin:4px 0'>
              <input type='radio' name='acao_portal' value='cancelar'{" checked" if cancela else ""}>
              <b>Cancelar e emitir nova</b><br>
              <span class='sub'>Cancelo a {n} na prefeitura e emito a nova em seguida. É o
              caminho quando a nota nova é de valor MENOR, e também quando o que mudou foi
              o <b>tomador</b> — aí o certo é a nota errada sair de cena por cancelamento,
              não por substituição.</span></label>
          </div>
          <label class='lbl'>Motivo (a prefeitura exige):
            <select name='motivo_codigo' style='width:100%;box-sizing:border-box;padding:8px;
                    border:1px solid #c8d0da;border-radius:6px'>{motivos}</select></label>
          <label class='lbl'>Em uma frase, o que aconteceu (15 a 255 letras):
            <input name='motivo_texto' value='Nota emitida com dado incorreto; refeita nesta'
                   style='width:100%;box-sizing:border-box;padding:8px;border:1px solid #c8d0da;
                   border-radius:6px'></label>
          <label class='lbl'><input type='checkbox' name='confirmo_cancelamento'>
            <b>Confirmo: tirar a NF {n} de cena e emitir a nota nova.</b></label>
          <button type='submit'>Tirar a NF {n} de cena e emitir a nova</button>
        </form>
      </div>
      <div class='card'><b>Se preferir fazer você mesmo no portal</b>
        <form method='post' action='{url_for('.emitir')}'>
          {hidden}
          <input type='hidden' name='ja_fiz_no_portal' value='on'>
          <input type='hidden' name='acao_portal' value='cancelado_a_mao'>
          <p class='sub'>Cancele (ou substitua) a {n} no portal e clique aqui: eu não mexo
          na prefeitura, só emito a nota nova e marco a {n} como Cancelada nos nossos
          registros. É o caminho de escape se a prefeitura recusar o automático.</p>
          <button type='submit' style='background:#55606d'>Já fiz no portal — só emitir</button>
        </form>
      </div>
      <p class='sub'>Fechar esta tela não faz nada: <b>nada sai de cena e nada é
      emitido</b>.</p>""")

    # ---- não deu para ler os valores: quem escolhe é ele, e nada é chutado ----
    return _doc("Antes de emitir", f"""
      <h1>A NF {n} precisa sair de cena antes da nota nova</h1>
      <p class='sub'>Eu faço as duas pontas sozinho — o que muda é COMO a nota antiga sai
      de cena na prefeitura. Só não consegui conferir os valores para decidir por você.</p>
      {diag}
      {avisos_card}
      <div class='card'>
        <form method='post' action='{url_for('.emitir')}'>
          {hidden}
          <input type='hidden' name='ja_fiz_no_portal' value='on'>
          <input type='hidden' name='motivo_texto'
                 value='Valor da medicao corrigido; nota trocada por outra'>
          <p><b>O que fazer com a NF {n}:</b></p>
          {_radio("substituir", "SUBSTITUIR — eu declaro a substituição e emito",
                  "Vale quando a nota nova é de valor IGUAL OU MAIOR. A substituição vai "
                  "dentro da declaração da nota nova e a plataforma cancela a antiga.")}
          {_radio("cancelar", "CANCELAR — eu cancelo na prefeitura e emito",
                  "Vale quando a nota nova é de valor MENOR: o município não aceita "
                  "substituir por menor.")}
          {_radio("cancelado_a_mao", "Eu faço no portal — você só emite",
                  "Caminho de escape: eu não mexo na prefeitura, só emito e marco a "
                  + n + " como Cancelada nos nossos registros.")}
          <label class='lbl'><input type='checkbox' name='confirmo_cancelamento'>
            <b>Confirmo: tirar a NF {n} de cena e emitir a nota nova.</b></label>
          <button type='submit'>Continuar</button>
        </form>
      </div>
      <p class='sub'>Fechar esta tela não faz nada: <b>nada sai de cena e nada é
      emitido</b>.</p>""")


@bp.route("/emitir", methods=["POST"])
def emitir():
    if not _token_ok():
        return Response(_pagina_erro("Acesso não autorizado."), status=403, mimetype="text/html")
    card_id = (request.form.get("card_id") or "").strip()
    token = request.form.get("token", "")
    discr = request.form.get("discriminacao", "")
    nota_sub = _so_num(request.form.get("nota_substituida"))
    tm_over = (request.form.get("tipo_medicao") or "").strip() if nota_sub else ""
    val_over = _parse_valor_br(request.form.get("valor")) if nota_sub else None
    serie_sub = (request.form.get("serie_sub") or "").strip() if nota_sub else ""
    if not card_id:
        return Response(_pagina_erro("card_id ausente."), status=400, mimetype="text/html")
    if request.form.get("confirmo") != "on":
        return Response(_pagina_erro("Você precisa marcar a confirmação antes de emitir."),
                        mimetype="text/html")

    # ---- A NOTA ANTIGA TEM DE SAIR DE CENA, E SÓ O PORTAL É DIFERENTE ----
    # Desenho pedido pelo dono em 17/11/2026, depois de ele bater em três paredes
    # seguidas (mensagem genérica, instrução errada para o caso, e navegar até
    # outra tela à mão):
    #
    #   "o correto é a própria automação entender o que precisa ser feito e
    #    sugerir. (…) para o pipe e para o homem não importa se é substituição ou
    #    se é cancelamento. E nem para a planilha. (…) O procedimento
    #    diferenciado fica só no sistema da prefeitura."
    #
    # Então: o sistema decide pelo VALOR, pergunta UMA vez o que ele vai fazer no
    # portal, e faz o resto — inclusive emitir a nota nova, quando o caso é
    # cancelamento. Aqui dentro os dois casos são idênticos: slot vira Cancelada,
    # planilha ganha CANCELADA, número sai do título do Omie.
    acao_portal = (request.form.get("acao_portal") or "").strip()
    if nota_sub and request.form.get("ja_fiz_no_portal") != "on":
        caso = _caso_da_nota_que_sai(card_id, nota_sub, val_over)
        campos = {"card_id": card_id, "token": token, "discriminacao": discr,
                  "nota_substituida": nota_sub, "tipo_medicao": tm_over,
                  "valor": val_over or "", "serie_sub": serie_sub, "confirmo": "on"}
        if request.form.get("ensaio") == "on":
            campos["ensaio"] = "on"
        return Response(_pagina_portal_primeiro(caso, card_id, nota_sub, token, campos),
                        mimetype="text/html")

    # "cancelar" = o SISTEMA cancela na prefeitura. "cancelado_a_mao" = ele já
    # cancelou no portal e aqui só se registra. Os dois seguem para a emissão.
    if (nota_sub and acao_portal in ("cancelar", "substituir")
            and request.form.get("confirmo_cancelamento") != "on"):
        return Response(_pagina_erro(
            "Você não marcou a confirmação do cancelamento. <b>Nada foi cancelado e nada "
            "foi emitido.</b> Cancelamento de nota fiscal não se desfaz, então ele só sai "
            "com a caixa marcada."), mimetype="text/html")

    with _LOCK:
        if card_id in _EMITINDO:
            return Response(_pagina_erro("Emissão já em andamento para este card."), mimetype="text/html")
        _EMITINDO.add(card_id)
    try:
        ctx = _worker.preparar(card_id, tipo_medicao_override=(tm_over or None),
                               valor_override=val_over, nota_substituida=(nota_sub or None))
        # A conferência de slots e a regra de "valor igual ou maior" viviam aqui.
        # Saíram junto com a substituição pela tela: elas só faziam sentido para
        # decidir se a nota antiga podia ser substituída por esta. O caminho de
        # hoje é o portal da prefeitura, e lá quem confere é ela.
        val = _val.checar(ctx["card"], ctx["r"], ignorar_numero=nota_sub or None)   # revalida no servidor
        if not val["ok"]:
            return Response(_pagina_erro("Bloqueado pela validação: " + " | ".join(val["bloqueios"])),
                            mimetype="text/html")
        if not ctx.get("assinado"):
            return Response(_pagina_erro("XML não assinado (certificado/senha ausente)."),
                            mimetype="text/html")

        dados = ctx["dados_rps"]
        dados.discriminacao = discr or getattr(dados, "discriminacao", "")

        # ---- CANCELAMENTO NA PREFEITURA, quando é o sistema que faz ----
        # Vem ANTES de emitir, de propósito: se a prefeitura recusar o
        # cancelamento, a nota antiga continua valendo e NÃO se deve emitir a
        # nova — duas notas válidas do mesmo serviço é o pior desfecho.
        log_cancel = ""
        chave_antiga = ""
        if nota_sub and acao_portal in ("cancelar", "substituir"):
            # A chave de acesso (50 dígitos) é o que identifica a nota antiga nos
            # DOIS mecanismos: no evento de cancelamento e no grupo `subst` da
            # declaração da nota nova.
            chave_antiga = _edps.chave_da_nota(
                ctx, nota_sub, _token_prefeitura(ctx["cred"]), _producao_permitida(),
                planilha=(ctx["gc"].open_by_key(_worker.ID_PROC) if ctx.get("gc") else None))
            if not chave_antiga:
                return Response(_pagina_erro(
                    f"Não achei a <b>chave de acesso</b> da NF {html.escape(str(nota_sub))} — "
                    f"sem ela a prefeitura não sabe qual nota cancelar, e <b>nada foi "
                    f"cancelado nem emitido</b>.<br><br>A chave tem 50 dígitos e está na "
                    f"DANFSe da nota. Caminhos: cancele a nota no portal e volte marcando "
                    f"<b>\"Já fiz no portal\"</b>, ou me diga a chave que eu incluo "
                    f"um campo para ela."), mimetype="text/html")

        if nota_sub and acao_portal == "cancelar":
            try:
                _edps.cancelar_nota(ctx, chave_antiga, _token_prefeitura(ctx["cred"]),
                                    _producao_permitida(),
                                    (request.form.get("motivo_codigo") or "1").strip(),
                                    request.form.get("motivo_texto") or "")
                log_cancel = (f">>> CANCELAMENTO NA PREFEITURA: a NF {nota_sub} foi "
                              f"cancelada (chave {chave_antiga}).\n")
            except _edps.CancelamentoRecusado as e:
                return Response(_pagina_erro_diag(
                    f"A prefeitura RECUSOU o cancelamento da NF {html.escape(str(nota_sub))}. "
                    f"<b>Ela continua válida, e a nota nova NÃO foi emitida</b> — emitir "
                    f"agora criaria duas notas válidas do mesmo serviço.",
                    str(e)), mimetype="text/html")
            except Exception as e:
                return Response(_pagina_erro_diag(
                    f"Não consegui cancelar a NF {html.escape(str(nota_sub))} na prefeitura. "
                    f"<b>Nada foi emitido.</b> Se a nota aparecer cancelada no portal, volte "
                    f"marcando \"Já fiz no portal\".",
                    f"{type(e).__name__}: {e}"), mimetype="text/html")

        # Ensaio: manda a MESMA declaração para o ambiente de homologação da
        # prefeitura, que não tem validade fiscal. Serve para ver a nota inteira
        # antes de emitir de verdade — e é o único jeito de ensaiar, porque não
        # existe "quase emitir" em produção.
        ensaio = request.form.get("ensaio") == "on"
        producao = _producao_permitida() and not ensaio

        data_emissao = datetime.date.today().isoformat()
        try:
            # SUBSTITUIÇÃO: a chave da nota antiga vai DENTRO da declaração da
            # nota nova (grupo `subst`), e a plataforma nacional cancela a antiga
            # por conta dela — nada de evento depois, nada de portal. Este grupo
            # sempre existiu no padrão; a tela dizia o contrário por engano meu.
            _sub_args = {}
            if nota_sub and acao_portal == "substituir" and chave_antiga:
                # O código da SUBSTITUIÇÃO é sempre 99 (Outros), e isso é escolha
                # consciente: os outros códigos oficiais (01 a 04) são sobre Simples
                # Nacional e imunidade/isenção, e o 05 é rejeição pelo tomador —
                # nenhum descreve "a nota saiu com um dado errado", que é o nosso
                # caso em todas as substituições até hoje. A razão de verdade vai no
                # motivo escrito. Mandar um código que não é o do caso seria declarar
                # à prefeitura algo que não aconteceu.
                _sub_args = {
                    "subst_chave": chave_antiga,
                    "subst_motivo": "99",
                    "subst_motivo_texto": request.form.get("motivo_texto") or "",
                }
                log_cancel = (f">>> SUBSTITUIÇÃO DECLARADA: esta nota substitui a NF "
                              f"{nota_sub} (chave {chave_antiga}); a plataforma "
                              f"nacional cancela a antiga.\n")
            dps = _dps.montar(ctx["card"], ctx["obra"], ctx["r"], dados,
                              ctx["prox"], ctx.get("ibge"), data_emissao, producao,
                              **_sub_args)
        except _dps.DadoIncompativel as e:
            return Response(_pagina_erro(f"Emissão barrada: {e}"), mimetype="text/html")

        try:
            def _registrar(id_dps):
                """Grava a declaração aceita. Se não der, RECLAMA ALTO.

                Silenciar aqui seria repetir o problema que esta gravação existe
                para resolver: a declaração ficar sem registro nenhum do nosso
                lado, e a identificação só existir na tela aberta."""
                if not ctx.get("gc"):
                    print(f">>> AVISO: sem acesso à planilha, a declaração {id_dps} "
                          f"NÃO foi registrada. Anote esta identificação.")
                    return
                _decl.registrar(ctx["gc"].open_by_key(_worker.ID_PROC), id_dps,
                                ctx.get("prox"), card_id,
                                obra=ctx["card"].get("codigo_obra", ""),
                                med=ctx["card"].get("numero_medicao", ""),
                                producao=producao)

            res = _edps.emitir(ctx, dps, _token_prefeitura(ctx["cred"]), producao,
                               espera_total_s=(_edps.ESPERA_ENSAIO_S if ensaio else None),
                               ao_aceitar=_registrar)
        except _edps.NotaTalvezTenhaSaido as e:
            # O caso delicado: a prefeitura aceitou, a nota pode existir. NÃO
            # oferecer "tentar de novo" aqui é de propósito — o botão oferecido é
            # o de CONFERIR, já com a identificação e o card dentro do link, para
            # ninguém ter de copiar 45 caracteres à mão.
            link = (f"{url_for('.declaracao')}?token={html.escape(token)}"
                    f"&id_dps={html.escape(e.id_dps)}&card_id={html.escape(card_id)}"
                    f"&ambiente={'producao' if producao else 'homologacao'}")
            corpo = (f"<h1>A prefeitura recebeu, e ainda está processando</h1>"
                     f"<div class='warn'>Isto <b>não é erro</b>: o processamento da "
                     f"declaração é uma fila do lado da prefeitura, e ela ainda não "
                     f"terminou. {'Como este foi um ENSAIO, não há nada pendente do nosso lado.' if ensaio else ''}</div>"
                     f"<p><a class='btn' href='{link}'>Conferir se a nota saiu</a></p>"
                     f"<p class='sub'>Pode clicar quantas vezes quiser: consultar não cria "
                     f"nada. {'' if ensaio else 'Se a nota tiver saído, essa tela termina o serviço — planilha, Omie, card, Drive e avisos.'}</p>"
                     f"<div class='card'><b>O que a prefeitura respondeu</b>"
                     f"<pre>{html.escape(str(e))}</pre></div>")
            return Response(_doc("Ainda processando", corpo), mimetype="text/html")
        except _edps.DeclaracaoRecusada as e:
            try:
                if ctx.get("gc"):
                    _decl.marcar_recusada(ctx["gc"].open_by_key(_worker.ID_PROC),
                                          e.id_dps, e.motivos)
            except Exception:
                pass
            return Response(_pagina_recusa(str(ctx.get("prox") or ""), e.motivos),
                            mimetype="text/html")
        except _edps.NotaNaoSaiu as e:
            return Response(_pagina_erro_diag(
                "A prefeitura NÃO emitiu a nota — nada foi criado, pode corrigir e tentar "
                "de novo.", str(e)), mimetype="text/html")
        except Exception as e:
            return Response(_pagina_erro_diag(
                "Falha ao emitir.", f"{type(e).__name__}: {e}"), mimetype="text/html")

        numero = res["numero"]
        codigo = ""                      # o código de verificação não existe no nacional
        data_iso = res["data_iso"] or data_emissao
        chave = res["chave"]

        nota_path = os.path.join(_DIR, f"NFSe_{numero}.xml")
        try:
            with open(nota_path, "w", encoding="utf-8") as fh:
                fh.write(res["xml_nacional"])
        except Exception:
            pass

        buf = io.StringIO()
        info_sub = None
        if log_cancel:
            buf.write(log_cancel)
        if ensaio:
            buf.write(f">>> ENSAIO em HOMOLOGAÇÃO — a nota {numero} NÃO tem validade "
                      f"fiscal, e nada foi gravado na planilha, no Omie, no card nem no "
                      f"Drive. Chave: {chave}\n\n")
            buf.write(res["xml_nacional"][:4000])
        else:
            try:
                with contextlib.redirect_stdout(buf):
                    _concluir.concluir(card_id, numero, codigo, data_iso, nota_path, ctx=ctx,
                                       id_dps=res.get("id_dps", "") if isinstance(res, dict) else "",
                                       nota_substituida=(nota_sub or None), nacional=True,
                                       chave_nacional=chave)
            except Exception as e:
                buf.write(f"\n>>> ERRO no concluir: {type(e).__name__}: {e}")
            # A nota antiga sai de cena — slot, planilha e título do Omie. Fica FORA
            # do try do concluir de propósito: em 09/11/2026 um erro no concluir
            # levou o cancelamento embora e a nota antiga continuou valendo.
            if nota_sub:
                try:
                    info_sub = _efeitos_substituicao(ctx, nota_sub, numero, buf,
                                                     regravar_retencoes=True)
                except Exception as e:
                    info_sub = None
                    buf.write(f"\n>>> ERRO ao cancelar a nota antiga: "
                              f"{type(e).__name__}: {e}")

        # A busca nacional em segundo plano não é mais disparada: ela existia para
        # ir atrás de uma nota que levava minutos para aparecer no nacional. Agora
        # a emissão JÁ acontece pelo nacional — a chave e o XML vêm na resposta.
        # A rota /emissao/nacional continua de pé para as notas antigas.

        rid = uuid.uuid4().hex
        _RESULTADOS[rid] = {"numero": numero, "codigo": codigo, "data": data_iso,
                            "log": buf.getvalue(), "card_id": card_id, "prox": ctx.get("prox"),
                            "sub": nota_sub or None, "chave": chave, "ensaio": ensaio,
                            "info_sub": info_sub}
        return redirect(url_for(".resultado", id=rid, token=token))
    except Exception as e:
        return Response(_pagina_erro(f"Erro ao emitir: {type(e).__name__}: {e}"), mimetype="text/html")
    finally:
        with _LOCK:
            _EMITINDO.discard(card_id)


@bp.route("/resultado", methods=["GET"])
def resultado():
    if not _token_ok():
        return Response(_pagina_erro("Acesso não autorizado."), status=403, mimetype="text/html")
    r = _RESULTADOS.get(request.args.get("id", ""))
    if not r:
        return Response(_pagina_erro("Resultado não encontrado (link expirou?)."), mimetype="text/html")
    return Response(_pagina_resultado(r), mimetype="text/html")


@bp.route("/manual", methods=["GET", "POST"])
def manual():
    """Registra no sistema uma nota que foi emitida NO PORTAL da prefeitura.

    Para que serve: quando o canal da emissão está fora do ar — como em
    07/10/2026, com a prefeitura aceitando a declaração e nunca transmitindo —
    a empresa não pode parar de faturar. A nota sai no portal, à mão, e esta
    tela faz todo o resto: planilha, Omie, card, Drive e avisos.

    **O XML manda nos dados, e isso não é preferência.** Dele saem número,
    chave, valores e datas como dados exatos. Do PDF seria preciso LER os
    números de um texto, e um valor lido errado iria para a planilha e para o
    Omie sem ninguém notar — em documento fiscal isso não se faz.

    **O PDF, quando anexado, entra como o documento.** O que o sistema desenha é
    uma réplica boa; o do portal é o original. Tendo o original, é ele que o
    cliente recebe.
    """
    if not _token_ok():
        return Response(_pagina_erro("Acesso não autorizado."), status=403, mimetype="text/html")
    token = request.values.get("token", "")
    card_id = (request.values.get("card_id") or "").strip()

    if request.method == "GET":
        return Response(_pagina_manual(token, card_id), mimetype="text/html")

    xml_texto = (request.form.get("xml") or "").strip()
    arquivo_xml = request.files.get("arquivo_xml")
    if arquivo_xml and arquivo_xml.filename:
        try:
            xml_texto = arquivo_xml.read().decode("utf-8", "replace").strip()
        except Exception as e:
            return Response(_pagina_manual(token, card_id,
                            aviso=f"Não consegui ler o arquivo do XML: {e}"),
                            mimetype="text/html")
    if not card_id or not xml_texto:
        return Response(_pagina_manual(token, card_id,
                        aviso="Preciso do número do card E do XML da nota "
                              "(o arquivo ou o texto colado)."), mimetype="text/html")

    pdf_bytes = None
    arquivo_pdf = request.files.get("arquivo_pdf")
    if arquivo_pdf and arquivo_pdf.filename:
        pdf_bytes = arquivo_pdf.read() or None

    try:
        numero, codigo, data_iso, eh_nacional, chave_nac = _ids_da_nota(xml_texto)
    except Exception as e:
        return Response(_pagina_manual(token, card_id,
                        aviso=f"O XML não pôde ser lido: {type(e).__name__}: {e}. "
                              f"Baixe o XML da nota no portal e tente de novo."),
                        mimetype="text/html")
    if not numero:
        return Response(_pagina_manual(token, card_id,
                        aviso="Não achei o número da nota dentro do XML. Confira se "
                              "baixou o XML da NOTA (e não o da declaração)."),
                        mimetype="text/html")

    tmp = os.path.join(_DIR, f"manual_{numero}.xml")
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(xml_texto)
    forcar_valores = request.form.get("ignorar_divergencia") == "on"
    buf = io.StringIO()
    try:
        with contextlib.redirect_stdout(buf):
            print(f">>> NOTA EMITIDA NO PORTAL — nº {numero}, modelo "
                  f"{'NACIONAL' if eh_nacional else 'antigo (ABRASF)'}"
                  f"{', com o PDF oficial anexado' if pdf_bytes else ''}.")
            # ⚠️ Mesma trava de valor do /emissao/recuperar, e pelo mesmo motivo:
            # o concluir grava as retenções a partir de um RECÁLCULO do card, e a
            # conclusão anterior limpa os campos de entrada dele. Esta tela é o
            # caminho da substituição manual — card que JÁ concluiu uma vez —, então
            # é justamente aqui que o recálculo sai errado.
            ctx_m = _worker.preparar(card_id)
            if not _conf.conferivel(xml_texto):
                print(">>> AVISO: o XML não traz os valores da nota, então NÃO deu para "
                      "conferir o que o card calcula contra o que foi emitido. Confira "
                      "na mão a retenção que foi para o Omie.")
            divs = [] if forcar_valores else _conf.divergencias(ctx_m["r"], xml_texto)
            if divs:
                print(">>> NÃO GRAVEI NADA. O que o card calcula hoje não é o que a nota "
                      "destacou:\n    " + "\n    ".join(divs) +
                      "\n    A causa quase sempre é a conclusão anterior ter limpado os "
                      "campos de entrada do card (Valor BDI diferenciado, valor parcial, "
                      "alíquotas). Repreencha o campo que falta no card e rode de novo — "
                      "ou marque \"gravar mesmo divergindo\" se quiser gravar assim.")
            else:
                if forcar_valores:
                    print(">>> ATENÇÃO: \"gravar mesmo divergindo\" marcado — os valores do "
                          "card NÃO foram conferidos contra o XML.")
                _concluir.concluir(card_id, numero, codigo, data_iso, tmp, ctx=ctx_m,
                                   nacional=eh_nacional, chave_nacional=chave_nac,
                                   pdf_municipal=pdf_bytes)
    except Exception as e:
        buf.write(f"\n>>> ERRO no processamento: {type(e).__name__}: {e}")
    finally:
        try:
            os.unlink(tmp)
        except OSError:
            pass

    rid = uuid.uuid4().hex
    _RESULTADOS[rid] = {"numero": numero, "codigo": codigo, "data": data_iso,
                        "log": buf.getvalue(), "card_id": card_id, "prox": None,
                        "sub": None, "chave": chave_nac, "ensaio": False}
    return redirect(url_for(".resultado", id=rid, token=token))


def _pagina_manual(token, card_id, aviso=""):
    t = html.escape(token)
    box = (f"<div class='warn'>{html.escape(aviso)}</div>") if aviso else ""
    return _doc("Nota emitida no portal", f"""
      <h1>Nota emitida no portal</h1>
      <p class='sub'>Use quando a nota foi emitida <b>à mão, no portal da
      prefeitura</b> — porque o canal automático estava fora, ou porque era um caso
      que só dá pelo portal. Daqui o sistema faz <b>todo o resto</b>: a linha na
      planilha, as retenções no Omie, o slot no card, os arquivos no Drive e os
      avisos. Ele <b>não emite nada</b>.</p>
      {box}
      <div class='card'>
        <form method='post' action='{url_for('.manual')}' enctype='multipart/form-data'>
          <div style='background:#eef5ff;border:1px solid #9cc0e8;border-radius:8px;padding:12px;margin-bottom:12px'>
            <label class='lbl' style='margin:0'><b>1. O XML da nota</b> — é daqui que
              saem os dados</label>
            <p class='sub' style='margin:6px 0'>Baixe o XML da nota no portal e jogue o
            arquivo aqui. Os números vêm dele, exatos; se eu tivesse que lê-los de um
            PDF, um valor mal lido iria para a planilha e para o Omie sem ninguém ver.</p>
            <input type='file' name='arquivo_xml' accept='.xml,text/xml'>
            <p class='sub' style='margin:8px 0 4px'>Ou cole o conteúdo do XML:</p>
            <textarea name='xml' rows='6' placeholder='&lt;?xml ...&gt;'></textarea>
          </div>

          <div style='background:#f6f8fb;border:1px solid #e1e7ee;border-radius:8px;padding:12px;margin-bottom:12px'>
            <label class='lbl' style='margin:0'><b>2. O PDF da nota</b> — opcional, mas
              melhor se tiver</label>
            <p class='sub' style='margin:6px 0'>Se você anexar o PDF do portal, é ele
            que vai para o Drive e para o cliente. Sem ele, o sistema desenha um
            parecido a partir do XML — fica bom, mas o do portal é o original.</p>
            <input type='file' name='arquivo_pdf' accept='.pdf,application/pdf'>
          </div>

          <label class='lbl'><b>3. Número do card no Pipefy</b>
            <input name='card_id' value='{html.escape(card_id)}' style='padding:8px;
                   border:1px solid #c8d0da;border-radius:6px'></label>
          <label class='lbl'><input type='checkbox' name='ignorar_divergencia'>
            <b>gravar mesmo divergindo</b> (deixe DESMARCADO)</label>
          <input type='hidden' name='token' value='{t}'>
          <button type='submit'>Registrar a nota e completar tudo</button>
        </form>
        <p class='sub'>Tem trava contra fazer duas vezes: se o número já estiver na
        "Notas BWS", ele avisa e não duplica nada.</p>
        <p class='sub'>E tem trava de valor: antes de gravar, os valores que o card
        calcula hoje são conferidos contra o XML da nota. Se o card já concluiu uma
        nota antes — o caso de toda substituição —, os campos de entrada dele foram
        limpos, e o recálculo daria retenção diferente da que a nota destacou. Nesse
        caso nada é gravado e a tela diz o que divergiu.</p>
      </div>""")


def _card_e_aba_notas(card_id):
    """Carrega SÓ o card do Pipefy e a aba 'Notas BWS'.

    Existe separado do `preparar` do worker de propósito: o `preparar` calcula a
    nota, resolve o município, abre o certificado e monta a declaração. Para
    consertar uma linha da planilha nada disso é necessário — e o cálculo daria
    número ERRADO, porque depois de emitir o card fica com doze campos limpos
    (valor parcial, tipo de medição, alíquotas, banco).
    """
    gc = _worker.cliente_gspread()
    cred = _worker.ler_credenciais(gc)
    token = cred.get("PIPEFY_TOKEN")
    if not token:
        raise KeyError("PIPEFY_TOKEN não encontrado na aba 'Credenciais'.")
    card = _pipefy.extrair_card(_pipefy.get_card(card_id, token))
    ws = _worker.abrir_aba(gc.open_by_key(_worker.ID_PROC), _worker.ABA_NOTAS)
    return card, ws


def _so_o_card(card_id):
    """Só o card do Pipefy e as credenciais — sem abrir a planilha de notas.

    Existe por conta de custo, e a conta é esta: `_card_aba_e_cred` abre a
    planilha e procura a aba 'Notas BWS', o que são 2 a 3 idas ao Google a mais.
    Quem só precisa LER um valor do card (a mensagem que explica o caminho da
    substituição, por exemplo) não tem por que pagar por isso.
    """
    gc = _worker.cliente_gspread()
    cred = _worker.ler_credenciais(gc)
    token = cred.get("PIPEFY_TOKEN")
    if not token:
        raise KeyError("PIPEFY_TOKEN não encontrado na aba 'Credenciais'.")
    return _pipefy.extrair_card(_pipefy.get_card(card_id, token)), cred


def _card_aba_e_cred(card_id):
    """O mesmo que `_card_e_aba_notas`, devolvendo também as credenciais.

    Quem precisa mexer no Omie (ou no Pipefy com o token em mão) precisa das
    credenciais, e carregar o card uma segunda vez só para isso seria um pedido a
    mais ao Pipefy a cada uso.
    """
    gc = _worker.cliente_gspread()
    cred = _worker.ler_credenciais(gc)
    token = cred.get("PIPEFY_TOKEN")
    if not token:
        raise KeyError("PIPEFY_TOKEN não encontrado na aba 'Credenciais'.")
    card = _pipefy.extrair_card(_pipefy.get_card(card_id, token))
    ws = _worker.abrir_aba(gc.open_by_key(_worker.ID_PROC), _worker.ABA_NOTAS)
    return card, ws, cred


def _bloco_falta(falta) -> str:
    """A lista de campos a repreencher no card, em destaque na tela."""
    if not falta:
        return ("<div class='ok'>O card não tem campo de entrada vazio — a nota nova "
                "pode ser emitida direto pela tela de emissão.</div>")
    itens = "".join(f"<li><b>{html.escape(nome)}</b> — {html.escape(por_que)}</li>"
                    for nome, por_que in falta)
    return ("<div class='warn'><b>Antes de emitir a nota nova, preencha no card:</b>"
            f"<ul>{itens}</ul>A conclusão da nota cancelada apagou esses campos — é o "
            "comportamento normal dela, não é defeito. Preencha no Pipefy, recarregue a "
            "tela de emissão e confira o espelho antes de emitir.</div>")


def _o_que_falta_para_reemitir(card) -> list:
    """Os campos que a conclusão anterior apagou e que a nota nova vai precisar.

    ⚠️ **Por que isto existe.** Registrado o cancelamento, a pessoa vai emitir a
    nota nova — e bate numa segunda parede, porque a conclusão da nota cancelada
    **apagou doze campos de entrada do card**. Dois deles barram a emissão com
    mensagem clara (Tipo de Medição e Banco). Um terceiro, o 'Valor BDI
    Diferenciado', não barra nada: vazio, ele só faz as retenções saírem a mais,
    em silêncio.

    Dizer isso na hora do cancelamento é mais barato do que deixar a pessoa
    descobrir uma parede por vez.
    """
    falta = []
    if not str(card.get("tipo_medicao") or "").strip():
        falta.append(("Tipo de Medição", "obrigatório — a emissão é barrada sem ele"))
    if not str(card.get("banco") or "").strip():
        falta.append(("Banco para Recebimento",
                      "obrigatório — a emissão é barrada sem ele"))
    if _val._dec_norm(card.get("bdi")) <= 0:
        falta.append(("Valor BDI Diferenciado",
                      "⚠️ NÃO barra a emissão. Se esta medição tem BDI diferenciado e "
                      "ele ficar vazio, as bases de INSS e ISS saem MAIORES e as "
                      "retenções vão a mais, sem aviso. Se a medição não tem BDI "
                      "diferenciado, não há o que preencher"))
    if not str(card.get("emissao_nf") or "").strip():
        falta.append(("Emissão de Nota Fiscal",
                      "vazio faz a nota sair pelo valor cheio da medição; se a nota "
                      "nova for parcial, remarque e preencha o 'Valor Parcial'"))
    return falta


def _pagina_cancelada(token, card_id="", numero="", aviso=""):
    t = html.escape(token)
    box = (f"<div class='warn'>{html.escape(aviso)}</div>") if aviso else ""
    return _doc("Nota cancelada no portal", f"""
      <h1>Nota cancelada no portal</h1>
      <p class='sub'>Cancela a nota <b>na prefeitura</b> (ou registra o cancelamento que
      você já fez no portal) e cuida do resto aqui dentro: marca o slot do card como
      <b>Cancelada</b>, escreve CANCELADA na linha da planilha 'Notas BWS' e tira o número
      da nota do título no Omie.</p>
      <div class='ok'><b>Esta tela é o CANCELAMENTO PURO:</b> a nota sai de cena e
      <b>não entra outra no lugar</b>. Se vai entrar uma nota nova, o caminho é a
      <b>tela de emissão</b> — põe o nº da nota antiga no campo da nota substituída,
      clica em Emitir, e ela cancela (ou substitui) e emite a nova de uma vez.</div>
      <div class='warn'><b>Para que isso serve, na prática:</b> enquanto a nota antiga
      continuar marcada como válida no card, ela <b>consome o teto da medição</b> e a
      emissão da nota nova é barrada ("soma das notas válidas excede o Valor da Medição").
      Registrado o cancelamento, a nota nova sai pela tela normal de emissão — e, por ser a
      única válida, ela regrava as retenções do título com os valores certos.</div>
      {box}
      <div class='card'>
        <form method='post' action='{url_for('.cancelada')}'>
          <label class='lbl'><b>Número do card no Pipefy</b>
            <input name='card_id' value='{html.escape(card_id)}' style='padding:8px;
                   border:1px solid #c8d0da;border-radius:6px'></label>
          <label class='lbl'><b>Número da nota cancelada</b> — curto ou longo, tanto faz
            <input name='numero' value='{html.escape(numero)}' placeholder='ex.: 3377 ou 2600000003377'
                   style='padding:8px;border:1px solid #c8d0da;border-radius:6px'></label>
          <label class='lbl'>Motivo (vai na observação da planilha e, quando eu cancelo
            na prefeitura, vai para ela também — aí precisa de 15 a 255 letras)
            <input name='motivo' value='Nota cancelada: servico nao prestado nesta medicao'
                   style='width:100%;box-sizing:border-box;padding:8px;border:1px solid #c8d0da;border-radius:6px'></label>

          <div style='background:#fff7ec;border:1px solid #e0a000;border-radius:8px;padding:12px;margin:12px 0'>
            <div style='font-weight:bold;color:#7a4a00;margin-bottom:8px'>Quem cancela na prefeitura?</div>
            <label class='lbl' style='margin:4px 0'>
              <input type='radio' name='quem_cancela' value='sistema' checked>
              <b>Eu — cancele na prefeitura por mim</b><br>
              <span class='sub'>Mando o evento de cancelamento com o certificado da
              empresa. Você não abre o portal.</span></label>
            <label class='lbl' style='margin:4px 0'>
              <input type='radio' name='quem_cancela' value='portal'>
              <b>Já cancelei no portal</b><br>
              <span class='sub'>Aí eu não toco na prefeitura: só registro aqui
              dentro.</span></label>
            <label class='lbl' style='margin:8px 0 0'>
              <input type='checkbox' name='motivo_codigo_2'>
              marcar se o motivo é <b>"serviço não prestado"</b> (sem marcar, vai como
              "erro na emissão")</label>
          </div>

          <label class='lbl'><input type='checkbox' name='confirmo'>
            <b>Confirmo o cancelamento desta nota.</b> Nota fiscal cancelada não
            volta.</label>
          <input type='hidden' name='token' value='{t}'>
          <button type='submit'>Cancelar</button>
        </form>
        <p class='sub'>O registro aqui dentro pode repetir sem medo: marcar duas vezes
        como cancelada não muda nada, e o número só sai do título do Omie se estiver lá.
        <b>O cancelamento na prefeitura, não</b> — ele acontece uma vez e não se desfaz.</p>
      </div>""")


@bp.route("/cancelada", methods=["GET", "POST"])
def cancelada():
    """Registra aqui dentro uma nota que foi CANCELADA no portal da prefeitura.

    ⚠️ **Por que esta tela existe — 17/11/2026, e era um impasse de verdade.** Uma
    nota saiu por R$ 13.053,64 quando devia ser R$ 13.053,54. O dono corrigiu o
    Valor da Medição no card, atualizou o título e foi substituir a nota — e não
    tinha caminho:

    - **substituir não resolve valor MENOR.** O município só aceita substituição
      por valor igual ou maior; valor menor é caso de **cancelamento**. E, desde
      07/10/2026, substituir pela tela não funciona de jeito nenhum.
    - **cancelar no portal, sozinho, não destravava a reemissão.** O slot do card
      continuava "válido", consumindo o teto da medição, e a tela de emissão
      barrava a nota nova. O único jeito de marcar a antiga como cancelada era o
      `/emissao/recuperar`, que **exige o XML de uma nota nova** — justamente a que
      ainda não podia ser emitida. Cachorro correndo atrás do próprio rabo.

    Esta tela corta esse nó: ela separa "registrar o cancelamento" de "registrar a
    nota nova", que são duas coisas diferentes e aconteciam só juntas.

    **Desde 03/12/2026 ela também cancela na prefeitura**, pelo evento `e101101`
    (as peças já existiam, usadas pela tela de emissão desde 17/11 — faltava ligar
    aqui). O cancelamento fiscal roda **antes** de qualquer marca interna: se a
    prefeitura recusar, nada é marcado, porque registro dizendo "cancelada" uma
    nota que continua válida na prefeitura é pior que registro nenhum. Quem já
    cancelou no portal marca "Já cancelei no portal" e aí ela só registra.

    **O que ela NÃO faz:** não apaga a linha da planilha (preserva o histórico, só
    marca) e não mexe nas retenções do título. Se vai entrar uma nota nova no
    lugar, o caminho é a tela de emissão — lá a nota nova regrava as retenções por
    passar a ser a primeira válida da medição.
    """
    if not _token_ok():
        return Response(_pagina_erro("Acesso não autorizado."), status=403, mimetype="text/html")
    token = request.values.get("token", "")
    card_id = (request.values.get("card_id") or "").strip()
    numero = _so_num(request.values.get("numero"))

    if request.method == "GET":
        return Response(_pagina_cancelada(token, card_id, numero), mimetype="text/html")

    motivo = (request.form.get("motivo") or "").strip()
    quem = (request.form.get("quem_cancela") or "sistema").strip()
    if not card_id or not numero:
        return Response(_pagina_cancelada(token, card_id, numero,
                        aviso="Preciso do número do card E do número da nota cancelada."),
                        mimetype="text/html")
    if request.form.get("confirmo") != "on":
        return Response(_pagina_cancelada(token, card_id, numero,
                        aviso="Marque a confirmação. Nada foi cancelado — nota fiscal "
                              "cancelada não volta, então isso só sai com a caixa "
                              "marcada."), mimetype="text/html")

    buf = io.StringIO()
    info = {"numero_antigo": numero, "card": "", "planilha": "", "omie": "",
            "ok_card": False, "ok_planilha": False, "ok_omie": False}
    try:
        with contextlib.redirect_stdout(buf):
            print(f">>> CANCELAMENTO da nota {numero}, card {card_id} — "
                  f"{'eu cancelo na prefeitura' if quem == 'sistema' else 'já cancelada no portal; só registro aqui'}.")
            card, ws_notas, cred = _card_aba_e_cred(card_id)
            print(f"    card {card_id}: obra {card.get('codigo_obra')} | "
                  f"medição {card.get('numero_medicao')}")

            # [0] a PREFEITURA — e vem antes de tudo, de propósito: se ela recusar,
            # nada é marcado aqui dentro. Registro dizendo "cancelada" uma nota que
            # continua válida na prefeitura é pior que registro nenhum.
            if quem == "sistema":
                ctx_cert = _ctx_minimo()
                ctx_cert["dados_rps"] = None
                chave = _edps.chave_da_nota(
                    ctx_cert, numero, _token_prefeitura(cred), _producao_permitida(),
                    planilha=(ctx_cert["gc"].open_by_key(_worker.ID_PROC)
                              if ctx_cert.get("gc") else None))
                if not chave:
                    raise RuntimeError(
                        f"não achei a chave de acesso (50 dígitos) da nota {numero}, e "
                        f"sem ela a prefeitura não sabe qual nota cancelar. NADA foi "
                        f"cancelado nem marcado. Cancele no portal e volte marcando "
                        f"'Já cancelei no portal'.")
                _edps.cancelar_nota(ctx_cert, chave, _token_prefeitura(cred),
                                    _producao_permitida(),
                                    "2" if request.form.get("motivo_codigo_2") == "on" else "1",
                                    motivo)
                info["prefeitura"] = f"nota {numero} cancelada na prefeitura (chave {chave})"
                info["ok_prefeitura"] = True
                print(f"[0] Prefeitura ......... {info['prefeitura']}")

            # [1] o slot do card
            try:
                rc = _sub.cancelar_no_card(card, numero, cred["PIPEFY_TOKEN"])
                info["card"], info["ok_card"] = rc["msg"], bool(rc.get("ok"))
                print(f"[1] Card (slot) ........ {rc['msg']}")
            except Exception as e:
                info["card"] = f"ERRO: {type(e).__name__}: {e}"
                print(f"[1] Card (slot) ........ ERRO: {e}")

            # [2] a linha da planilha
            try:
                rp = _sub.cancelar_na_planilha(ws_notas, numero, motivo=motivo)
                info["planilha"], info["ok_planilha"] = rp["msg"], bool(rp.get("ok"))
                print(f"[2] Notas BWS .......... {rp['msg']}")
            except Exception as e:
                info["planilha"] = f"ERRO: {type(e).__name__}: {e}"
                print(f"[2] Notas BWS .......... ERRO: {e}")

            # [3] o número no título do Omie
            try:
                integracao = card.get("omie_integracao", "")
                if not integracao:
                    info["omie"] = "card sem código de integração do Omie — nada a tirar lá"
                    info["ok_omie"] = True
                else:
                    _, doc = omie.remover_documento(cred, integracao,
                                                    omie.numero_curto(numero))
                    info["omie"] = (f"nº {numero} tirado do título "
                                    f"(documento agora: {doc or '(vazio)'})")
                    info["ok_omie"] = True
                print(f"[3] Omie (título) ...... {info['omie']}")
            except Exception as e:
                info["omie"] = f"ERRO: {type(e).__name__}: {e}"
                print(f"[3] Omie (título) ...... ERRO: {e}")

            # o que a conclusão anterior apagou e a nota nova vai precisar
            try:
                info["falta"] = _o_que_falta_para_reemitir(card)
                if info["falta"]:
                    print("[4] Antes de reemitir ... preencher no card: "
                          + ", ".join(n for n, _ in info["falta"]))
            except Exception as e:
                print(f"[4] Antes de reemitir ... não consegui conferir: {e}")

            # o que sobrou de válido, para ele saber se a reemissão está liberada
            try:
                card2 = _pipefy.extrair_card(_pipefy.get_card(card_id, cred["PIPEFY_TOKEN"]))
                validas = [x for x in _val.slots_preenchidos(card2) if x["valida"]]
                soma = sum((x["valor"] for x in validas), Decimal("0"))
                teto = _val._dec_norm(card2.get("valor_medicao"))
                info["sobrou"] = (f"Ainda válidas no card: {len(validas)} nota(s), "
                                  f"R$ {_val.brl(soma)}. Valor da Medição: R$ "
                                  f"{_val.brl(teto)}. Cabe emitir até R$ "
                                  f"{_val.brl(teto - soma)}.")
                print(f"[5] Teto da medição .... {info['sobrou']}")
            except Exception as e:
                print(f"[5] Teto da medição .... não consegui conferir: {e}")
    except Exception as e:
        buf.write(f"\n>>> ERRO: {type(e).__name__}: {e}")

    corpo = (f"<h1>Cancelamento da NF {html.escape(numero)} registrado</h1>"
             + _painel_substituicao(info)
             + (f"<div class='ok'>{html.escape(info['sobrou'])}</div>"
                if info.get("sobrou") else "")
             + _bloco_falta(info.get("falta"))
             + "<div class='warn'>As <b>retenções do título no Omie continuam as da nota "
               "cancelada</b>. Quem as corrige é a nota nova: ao emiti-la pela tela normal, "
               "ela passa a ser a primeira válida da medição e regrava as retenções com os "
               "valores certos.</div>"
             + f"<div class='card'><b>Log</b><pre>{html.escape(buf.getvalue())}</pre></div>")
    return Response(_doc("Cancelamento registrado", corpo), mimetype="text/html")


@bp.route("/planilha", methods=["GET", "POST"])
def planilha():
    """Acrescenta SÓ a linha da 'Notas BWS' — e não toca em mais nada.

    Para que serve: a nota saiu certa, o Omie recebeu as retenções, o card tem o
    slot preenchido, o cliente recebeu os arquivos — e a linha da planilha não
    entrou (queda no meio do caminho, erro de rede na gravação). Aqui só falta a
    planilha.

    **Por que não usar "Recuperar entrega" ou "Nota emitida no portal":** as duas
    rodam a conclusão inteira. Elas preencheriam um SEGUNDO slot no card, mexeriam
    no Omie de novo e mandariam o WhatsApp outra vez. Para quem só precisa da
    linha, isso cria três problemas no lugar de resolver um.

    **Os valores vêm do XML, não do card.** A conclusão limpa doze campos de
    entrada do card ao terminar; recalcular a nota a partir dele dias depois daria
    números diferentes dos que foram emitidos de fato. Do card ficam só o código
    da obra e o número da medição, que sobrevivem à limpeza.
    """
    if not _token_ok():
        return Response(_pagina_erro("Acesso não autorizado."), status=403, mimetype="text/html")
    token = request.values.get("token", "")
    card_id = (request.values.get("card_id") or "").strip()

    if request.method == "GET":
        return Response(_pagina_planilha(token, card_id), mimetype="text/html")

    xml_texto = (request.form.get("xml") or "").strip()
    arquivo = request.files.get("arquivo_xml")
    if arquivo and arquivo.filename:
        try:
            xml_texto = arquivo.read().decode("utf-8", "replace").strip()
        except Exception as e:
            return Response(_pagina_planilha(token, card_id,
                            aviso=f"Não consegui ler o arquivo do XML: {e}"),
                            mimetype="text/html")
    if not card_id or not xml_texto:
        return Response(_pagina_planilha(token, card_id,
                        aviso="Preciso do número do card E do XML da nota (o arquivo "
                              "ou o texto colado). Os valores saem do XML."),
                        mimetype="text/html")

    try:
        numero, _cod, data_iso, eh_nacional, _chave = _ids_da_nota(xml_texto)
    except Exception as e:
        return Response(_pagina_planilha(token, card_id,
                        aviso=f"O XML não pôde ser lido: {type(e).__name__}: {e}. "
                              f"Baixe o XML da nota e tente de novo."),
                        mimetype="text/html")
    if not numero or not data_iso:
        return Response(_pagina_planilha(token, card_id,
                        aviso="Não achei o número e a data da nota dentro do XML. "
                              "Confira se baixou o XML da NOTA (e não o da declaração)."),
                        mimetype="text/html")

    buf = io.StringIO()
    try:
        with contextlib.redirect_stdout(buf):
            print(f">>> SÓ A LINHA DA PLANILHA — nota {numero}, modelo "
                  f"{'NACIONAL' if eh_nacional else 'antigo (ABRASF)'}. "
                  f"Omie, card, Drive e WhatsApp NÃO são tocados.")
            valores = _notas.valores_do_xml(xml_texto)
            print(f"    valores lidos do XML: total R$ {_preview.brl(valores.valor_total)} | "
                  f"líquido R$ {_preview.brl(valores.valor_liquido)} | "
                  f"ISS R$ {_preview.brl(valores.iss)} | INSS R$ {_preview.brl(valores.inss)} | "
                  f"IR R$ {_preview.brl(valores.ir)} | PIS R$ {_preview.brl(valores.pis)} | "
                  f"COFINS R$ {_preview.brl(valores.cofins)}")
            card, ws = _card_e_aba_notas(card_id)
            print(f"    card {card_id}: obra {card.get('codigo_obra')} | "
                  f"medição {_notas._num_medicao(card)}")
            if _notas.gravar_linha(ws, card, None, valores, numero, data_iso):
                print(f">>> Linha da nota {numero} gravada na 'Notas BWS'.")
            else:
                print(f">>> A nota {numero} JÁ estava na 'Notas BWS' — não dupliquei nada.")
    except Exception as e:
        buf.write(f"\n>>> ERRO: {type(e).__name__}: {e}")

    rid = uuid.uuid4().hex
    _RESULTADOS[rid] = {"numero": numero, "codigo": "", "data": data_iso,
                        "log": buf.getvalue(), "card_id": card_id, "prox": None,
                        "sub": None, "chave": "", "ensaio": False,
                        "so_planilha": True}
    return redirect(url_for(".resultado", id=rid, token=token))


def _pagina_planilha(token, card_id, aviso=""):
    t = html.escape(token)
    box = (f"<div class='warn'>{html.escape(aviso)}</div>") if aviso else ""
    return _doc("Só a linha da planilha", f"""
      <h1>Só a linha da planilha</h1>
      <p class='sub'>Use quando a nota <b>já saiu certa em tudo</b> — Omie, card,
      arquivos, cliente — e <b>só a linha da "Notas BWS" não entrou</b>. Esta tela
      grava essa linha e <b>não mexe em mais nada</b>: não emite nota, não toca no
      Omie, não preenche slot no card, não manda WhatsApp.</p>
      <p class='sub'>Se o que faltou foi mais do que a planilha, a tela certa é
      <a href='{url_for('.recuperar')}?token={t}'>Recuperar entrega</a>; se a nota
      foi emitida à mão no portal, é
      <a href='{url_for('.manual')}?token={t}'>Nota emitida no portal</a>. As duas
      fazem o serviço completo — e usar uma delas aqui preencheria um segundo slot
      no card e mandaria o aviso ao cliente de novo. Se a nota foi
      <b>cancelada</b> no portal, é
      <a href='{url_for('.cancelada')}?token={t}'>Nota cancelada no portal</a>.</p>
      {box}
      <div class='card'>
        <form method='post' action='{url_for('.planilha')}' enctype='multipart/form-data'>
          <div style='background:#eef5ff;border:1px solid #9cc0e8;border-radius:8px;padding:12px;margin-bottom:12px'>
            <label class='lbl' style='margin:0'><b>1. O XML da nota</b> — é daqui que
              saem os valores</label>
            <p class='sub' style='margin:6px 0'>Os valores da linha vêm do XML, e não
            do card: ao concluir, o sistema limpa doze campos de entrada do card
            (valor parcial, tipo de medição, alíquotas, banco), então recalcular a
            nota hoje daria números diferentes dos que foram emitidos.</p>
            <input type='file' name='arquivo_xml' accept='.xml,text/xml'>
            <p class='sub' style='margin:8px 0 4px'>Ou cole o conteúdo do XML:</p>
            <textarea name='xml' rows='6' placeholder='&lt;?xml ...&gt;'></textarea>
          </div>
          <label class='lbl'><b>2. Número do card no Pipefy</b> — dele saem só o
            código da obra e o número da medição
            <input name='card_id' value='{html.escape(card_id)}' style='padding:8px;
                   border:1px solid #c8d0da;border-radius:6px'></label>
          <input type='hidden' name='token' value='{t}'>
          <button type='submit'>Gravar a linha na planilha</button>
        </form>
        <p class='sub'>Tem trava contra fazer duas vezes: se o número já estiver na
        coluna "Nº Nota" da "Notas BWS", ele avisa e não grava nada.</p>
      </div>""")

@bp.route("/faturamento", methods=["GET", "POST"])
def faturamento():
    """Consolida as notas numa aba só — a base da futura tela de Faturamento.

    Pedido do dono em 09/10/2026: a informação de uma nota está espalhada por
    cinco planilhas, e ele quer uma base só para fazer a gestão das notas
    emitidas numa tela (no Análise de SPs), em vez de na "Notas BWS".

    **Roda em LOTES, e é de propósito.** São ~3.300 notas antigas; ler e escrever
    tudo de uma vez prenderia uma das quatro threads do serviço por minutos — foi
    assim que o monorepo caiu em 07/10/2026. Cada rodada processa um lote e diz
    quantas faltam; clicar de novo continua de onde parou. Rodar duas vezes não
    duplica: a chave é o número da nota.
    """
    if not _token_ok():
        return Response(_pagina_erro("Acesso não autorizado."), status=403, mimetype="text/html")
    token = request.values.get("token", "")
    if request.method == "GET":
        return Response(_pagina_faturamento(token), mimetype="text/html")

    try:
        limite = max(1, min(int(request.form.get("limite") or _bfat.LOTE_PADRAO), 2000))
    except ValueError:
        limite = _bfat.LOTE_PADRAO

    buf = io.StringIO()
    try:
        with contextlib.redirect_stdout(buf):
            gc = _worker.cliente_gspread()
            print(f">>> Consolidando até {limite} notas na aba "
                  f"'{_bfat.ABA}'. Nada é apagado e nada é emitido.")
            print("    A C. Diários NÃO é lida: obra, contrato, tributação, "
                  "empresa e SCP são atributos da obra, e a tela cruza pelo código.")
            r = _bfat.consolidar(gc.open_by_key(_worker.ID_PROC), limite=limite)
            print(f">>> {r['gravadas']} nota(s) gravada(s); {r['ja_estavam']} já "
                  f"estavam; FALTAM {r['faltam']}; total na base: "
                  f"{r['total_na_base']}.")
            if r["faltam"]:
                print(">>> Clique de novo para continuar de onde parou.")
            else:
                print(">>> Acabou: todas as notas da 'Notas BWS' estão na base.")
    except Exception as e:
        buf.write(f"\n>>> ERRO: {type(e).__name__}: {e}")
    return Response(_pagina_faturamento(token, log=buf.getvalue()),
                    mimetype="text/html")


def _pagina_faturamento(token, log=""):
    t = html.escape(token)
    caixa = (f"<div class='card'><b>O que aconteceu</b><pre>{html.escape(log)}</pre></div>"
             if log else "")
    return _doc("Base de Faturamento", f"""
      <h1>Base de Faturamento</h1>
      <p class='sub'>Junta numa aba só (<b>{html.escape(_bfat.ABA)}</b>) o que hoje
      está espalhado por cinco planilhas: a "Notas BWS", a "Notas BWS Links", o
      "Controle Nacional", a C. Diários (obra, contrato, tributação, alíquota,
      <b>empresa</b>) e a "Protocolos" (o card do Pipefy e o código do Omie).</p>
      <p class='sub'>É ela que vai alimentar a tela de Faturamento. <b>Não apaga
      nada</b>, não emite nada e não mexe na "Notas BWS" — só lê e escreve na aba
      nova.</p>
      <div class='warn'><b>Roda em lotes.</b> São milhares de notas; fazer tudo de
      uma vez prenderia o serviço. Cada clique processa um lote e diz quantas
      faltam — clique de novo até acabar. Repetir não duplica.</div>
      {caixa}
      <div class='card'>
        <form method='post' action='{url_for('.faturamento')}'>
          <label class='lbl'>Quantas notas nesta rodada
            <input name='limite' value='{_bfat.LOTE_PADRAO}' style='padding:8px;
                   border:1px solid #c8d0da;border-radius:6px;width:120px'></label>
          <input type='hidden' name='token' value='{t}'>
          <button type='submit'>Consolidar este lote</button>
        </form>
        <p class='sub'>Três campos que a base guarda e a "Notas BWS" nunca
        guardou: o <b>período da medição</b>, o <b>corpo da nota</b> e a
        <b>empresa/SCP</b> que faturou. Para as notas antigas eles ficam vazios —
        não existem em lugar nenhum; para as novas, o emissor grava.</p>
      </div>
      <p class='sub' style='text-align:center'>
        <a href='{url_for('.declaracao')}?token={t}'>Conferir declaração</a> &nbsp;·&nbsp;
        <a href='{url_for('.diag')}?token={t}'>Diagnóstico</a>
      </p>""")


@bp.route("/omie", methods=["GET", "POST"])
def omie_tributos():
    """Conferir e equalizar os TRIBUTOS do título no Omie.

    As três operações que o dono quer manter (09/10/2026): consulta, equalização
    e atualização dos tributos. Elas viviam num Apps Script da planilha, com a
    credencial do Omie em texto claro; aqui a credencial vem da aba Credenciais.

    **Conferir é só leitura.** Ela consulta o título de cada nota, rateia o valor
    dele entre as notas daquele título (fechando ao centavo) e grava na base o
    que o Omie tem — mais a divergência. Nada é alterado no Omie.

    **Equalizar ESCREVE no Omie, e por isso exige confirmação marcada.** A
    direção é sempre a mesma: a nota manda, o título obedece. O que vai para o
    Omie é a soma dos tributos das notas válidas daquele título — nunca o
    contrário, porque nota fiscal não se desfaz e título é registro interno.
    """
    if not _token_ok():
        return Response(_pagina_erro("Acesso não autorizado."), status=403, mimetype="text/html")
    token = request.values.get("token", "")
    if request.method == "GET":
        return Response(_pagina_omie(token), mimetype="text/html")

    escrever = request.form.get("confirmo_escrever") == "on"
    try:
        limite = max(1, min(int(request.form.get("limite") or 40), 300))
    except ValueError:
        limite = 40

    buf = io.StringIO()
    try:
        with contextlib.redirect_stdout(buf):
            gc = _worker.cliente_gspread()
            cred = _worker.ler_credenciais(gc)
            ws = _bfat._ws(gc.open_by_key(_worker.ID_PROC))
            linhas = _bfat.ler_linhas(ws)
            grupos = _ocf.agrupar_por_titulo(linhas)
            sem_titulo = len(linhas) - sum(len(v) for v in grupos.values())
            print(f">>> {len(linhas)} nota(s) na base; {len(grupos)} título(s) do "
                  f"Omie; {sem_titulo} sem código de integração (ficam de fora).")
            print(f">>> Modo: {'CONFERIR E EQUALIZAR (escreve no Omie)' if escrever else 'SÓ CONFERIR (leitura)'}.")

            atualizar, conferidos, equalizados, divergentes = [], 0, 0, 0
            sem_tributo = 0
            for codigo, notas in list(grupos.items())[:limite]:
                try:
                    titulo = omie.ler_titulo(omie.consultar(cred, codigo))
                except Exception as e:
                    print(f"  [{codigo}] consulta falhou: {type(e).__name__}: {e}")
                    continue
                conferivel = _ocf.tem_tributos_declarados(notas)
                desejado = _ocf.somar_tributos(notas)
                fora = _ocf.precisa_equalizar(titulo, desejado) if conferivel else []
                partes = _ocf.ratear_titulo(notas, titulo)
                for d in notas:
                    _ocf.aplicar_no_registro(
                        d, titulo, partes.get(_bfat._txt(d.get("nota_numero"))))
                    atualizar.append(d)
                conferidos += 1
                if not conferivel:
                    # Nota antiga não tem tributo declarado — o emissor nunca os
                    # gravou. Equalizar aqui ZERARIA as retenções do Omie, que
                    # são a única cópia que existe delas.
                    sem_tributo += 1
                    print(f"  [{codigo}] sem tributo na NOTA — conferido e "
                          f"gravado na base, mas NÃO equalizável.")
                elif fora:
                    divergentes += 1
                    nomes = ", ".join(f"{t.upper()}: Omie {titulo.get(t)} × notas "
                                      f"{desejado.get(t)}" for t in fora)
                    print(f"  [{codigo}] DIVERGE em {nomes}")
                    if escrever:
                        try:
                            omie.alterar_tributos(cred, codigo, desejado)
                            equalizados += 1
                            print(f"  [{codigo}] equalizado no Omie.")
                        except Exception as e:
                            print(f"  [{codigo}] ERRO ao gravar: {type(e).__name__}: {e}")

            gravadas = _bfat.gravar_lote(ws, atualizar)
            print(f">>> {conferidos} título(s) conferido(s); {divergentes} "
                  f"divergente(s); {equalizados} equalizado(s) no Omie; "
                  f"{sem_tributo} sem tributo na nota (não equalizáveis); "
                  f"{gravadas} linha(s) da base atualizada(s).")
            if len(grupos) > limite:
                print(f">>> FALTAM {len(grupos) - limite} título(s). Clique de novo.")
    except Exception as e:
        buf.write(f"\n>>> ERRO: {type(e).__name__}: {e}")
    return Response(_pagina_omie(token, log=buf.getvalue()), mimetype="text/html")


@bp.route("/omie_numero", methods=["POST"])
def omie_numero():
    """Acerta o NÚMERO da nota no título do Omie — a reparação de 09/10/2026.

    Por que precisa existir: o campo `numero_documento_fiscal` do Omie aceita 20
    caracteres, e com os números de 13 dígitos do padrão nacional **duas notas já
    não cabem**. A nota 2600000003294 falhou nesse passo e o título ficou sem o
    número dela. O conserto (mandar o número curto) resolve as próximas, mas não
    volta atrás: a emissão já passou, e a conclusão tem trava contra repetir.

    É idempotente: o número é acumulado sem duplicar, e esta tela **não toca nas
    retenções** — só no campo do número.
    """
    if not _token_ok():
        return Response(_pagina_erro("Acesso não autorizado."), status=403, mimetype="text/html")
    token = request.values.get("token", "")
    numero = (request.form.get("numero") or "").strip()
    if not numero:
        return Response(_pagina_omie(token, log=">>> Informe o número da nota."),
                        mimetype="text/html")

    buf = io.StringIO()
    try:
        with contextlib.redirect_stdout(buf):
            gc = _worker.cliente_gspread()
            cred = _worker.ler_credenciais(gc)
            ws = _bfat._ws(gc.open_by_key(_worker.ID_PROC))
            alvo = _worker.sequencial_da_nota(numero)
            achada = None
            for d in _bfat.ler_linhas(ws):
                if _worker.sequencial_da_nota(d.get("nota_numero")) == alvo:
                    achada = d
                    break
            if not achada:
                print(f">>> A nota {numero} não está na Base Faturamento. Rode a "
                      f"'Base de Faturamento' primeiro, ou confira o número.")
            elif not _bfat._txt(achada.get("omie_codigo_integracao")):
                print(f">>> A nota {numero} está na base, mas SEM código de "
                      f"integração do Omie — não há título para acertar.")
            else:
                codigo = _bfat._txt(achada["omie_codigo_integracao"])
                antes = omie._ler_num_doc(omie.consultar(cred, codigo))
                print(f">>> Título {codigo}: o campo tinha '{antes}'.")
                _, doc = omie.adicionar_numero(cred, codigo, achada["nota_numero"])
                print(f">>> Agora tem '{doc}'. As retenções NÃO foram tocadas.")
    except Exception as e:
        buf.write(f"\n>>> ERRO: {type(e).__name__}: {e}")
    return Response(_pagina_omie(token, log=buf.getvalue()), mimetype="text/html")


def _pagina_omie(token, log=""):
    t = html.escape(token)
    caixa = (f"<div class='card'><b>O que aconteceu</b><pre>{html.escape(log)}</pre></div>"
             if log else "")
    return _doc("Tributos no Omie", f"""
      <h1>Tributos no Omie</h1>
      <p class='sub'>As três operações que sobraram do Apps Script da planilha:
      <b>consultar</b> o título, <b>equalizar</b> os tributos e <b>atualizar</b> o
      Omie. O resto das funções daquele script não veio.</p>
      <div class='warn'><b>Nota antiga não é equalizável, e isso é trava de
        propósito.</b> O emissor nunca gravou tributo nenhum até 09/10/2026, então
        as notas antigas chegam à base <b>sem tributo declarado</b>. Equalizar
        nesse caso zeraria as retenções no Omie — que são a única cópia que existe
        delas. A tela confere, grava o que o Omie tem, e <b>não equaliza</b>.</div>
      <div class='card'><b>Como ela pensa</b>
        <p class='sub'>A <b>nota manda, o título obedece</b>. O que pode ir para o
        Omie é a <b>soma dos tributos das notas válidas</b> daquele título — nunca
        o contrário: nota fiscal não se desfaz, título é registro interno. Nota
        <b>cancelada fica fora</b> da soma.</p>
        <p class='sub'>Um título cobre várias notas. Para mostrar quanto do título
        cabe a cada uma, o valor é <b>rateado pelo valor bruto da nota, fechando ao
        centavo</b> — senão a conferência acusaria um centavo de diferença em toda
        nota, e alarme assim deixa de ser lido.</p>
      </div>
      {caixa}
      <div class='card'>
        <form method='post' action='{url_for('.omie_tributos')}'>
          <label class='lbl'>Quantos títulos nesta rodada
            <input name='limite' value='40' style='padding:8px;border:1px solid
                   #c8d0da;border-radius:6px;width:110px'></label>
          <div class='err' style='margin:12px 0'>
            <label><input type='checkbox' name='confirmo_escrever'>
            &nbsp;<b>Também ALTERAR os tributos no Omie</b> onde houver
            divergência.</label>
            <p class='sub' style='margin:6px 0 0'>Desmarcado, esta tela só
            <b>confere</b> e grava o resultado na base — não toca no Omie. Marcado,
            ela <b>escreve no sistema financeiro</b>: confira a lista de
            divergências de uma rodada só de leitura antes.</p>
          </div>
          <input type='hidden' name='token' value='{t}'>
          <button type='submit'>Rodar</button>
        </form>
        <p class='sub'>Roda em lotes e diz quantos títulos faltam. Conferir de novo
        é seguro: consulta não altera nada.</p>
      </div>
      <div class='card'><b>Acertar o número da nota no título</b>
        <p class='sub'>Use quando a emissão falhou justamente nesse passo e o
        título ficou sem o número da nota. O campo do Omie aceita <b>20
        caracteres</b>, e com os números de 13 dígitos do padrão nacional duas
        notas já não cabiam — por isso o sistema passou a gravar ali o número
        <b>curto</b> (3294, e não 2600000003294), que é o mesmo formato que os
        títulos antigos já têm.</p>
        <form method='post' action='{url_for('.omie_numero')}'>
          <label class='lbl'>Número da nota (curto ou longo, tanto faz)
            <input name='numero' style='padding:8px;border:1px solid #c8d0da;
                   border-radius:6px;width:220px'></label>
          <input type='hidden' name='token' value='{t}'>
          <button type='submit'>Acertar o número</button>
        </form>
        <p class='sub'>Não mexe nas retenções e pode repetir: o número é
        acumulado sem duplicar.</p>
      </div>
      <p class='sub' style='text-align:center'>
        <a href='{url_for('.faturamento')}?token={t}'>Base de Faturamento</a> &nbsp;·&nbsp;
        <a href='{url_for('.diag')}?token={t}'>Diagnóstico</a>
      </p>""")


@bp.route("/declaracao", methods=["GET", "POST"])
def declaracao():
    """Pergunta à prefeitura se uma declaração já virou nota — e termina o serviço.

    Esta tela existe por causa do único aperto de verdade desta área: a
    prefeitura aceita a declaração, a nota PODE existir, e emitir de novo criaria
    a segunda nota do mesmo serviço. A saída nunca é reenviar: é perguntar.

    Com o card informado e a nota pronta, ela roda o pós-emissão inteiro
    (planilha, Omie, card, Drive, avisos). A trava anti-duplicação do `concluir`
    continua valendo, então repetir a consulta é seguro.
    """
    if not _token_ok():
        return Response(_pagina_erro("Acesso não autorizado."), status=403, mimetype="text/html")
    token = request.values.get("token", "")
    id_dps = "".join(c for c in (request.values.get("id_dps") or "") if c.isalnum()).upper()
    card_id = (request.values.get("card_id") or "").strip()
    producao = (request.values.get("ambiente") or "producao") != "homologacao"

    if request.method == "GET" and not id_dps:
        # Lista o que está em aberto: é o que dispensa guardar a identificação.
        abertas, erro_lista = [], ""
        try:
            abertas = _decl.listar_abertas(_ctx_minimo()["gc"].open_by_key(_worker.ID_PROC))
        except Exception as e:
            erro_lista = f"{type(e).__name__}: {e}"
        return Response(_pagina_declaracao(token, "", "", abertas=abertas,
                                           erro_lista=erro_lista), mimetype="text/html")

    if not id_dps.startswith("DPS"):
        return Response(_pagina_declaracao(
            token, id_dps, card_id,
            aviso="A identificação da declaração começa com DPS e tem 45 caracteres. "
                  "Ela aparece na mensagem que a emissão mostrou."), mimetype="text/html")

    numero_esperado, _ano = _edps.numero_da_declaracao(id_dps)

    # Encerrar a declaração à mão. Existe porque a API pode nunca contar a
    # recusa: a declaração da nota 3281 ficou um dia respondendo "em
    # processamento" para a consulta enquanto o PORTAL da prefeitura já a
    # mostrava como "Processado com Erros", e depois como recusada no nacional.
    #
    # ⚠️ Isto NÃO libera o número, e essa parte mudou em 08/10/2026: na primeira
    # versão ela liberava, o número 3281 foi reusado e a prefeitura respondeu
    # EL99 ("chave informada para a DPS não existe no repositório municipal").
    # Número já enviado é número gasto. Encerrar serve para a lista parar de
    # pedir conferência de algo que já morreu — nada mais.
    #
    # Não emite, não cancela e não apaga nada.
    if request.values.get("encerrar") == "1" or request.values.get("liberar") == "1":
        try:
            ok = _decl.marcar_recusada(
                _ctx_minimo()["gc"].open_by_key(_worker.ID_PROC), id_dps,
                ["liberada à mão na tela: o portal da prefeitura mostra esta "
                 "declaração como recusada / processada com erros"])
        except Exception as e:
            return Response(_pagina_declaracao(
                token, id_dps, card_id,
                aviso=f"Não consegui liberar: {type(e).__name__}: {e}"),
                mimetype="text/html")
        if not ok:
            return Response(_pagina_declaracao(
                token, id_dps, card_id,
                aviso="Não achei essa declaração na aba de controle — confira a "
                      "identificação."), mimetype="text/html")
        return Response(_pagina_explicacao(
            f"<h1>Declaração encerrada</h1>"
            f"<div class='ok'>Marquei esta declaração como <b>recusada</b>: ela sai da "
            f"lista e o sistema para de pedir conferência dela.</div>"
            f"<div class='warn'>O número "
            f"{('<b>' + html.escape(numero_esperado) + '</b> ') if numero_esperado else ''}"
            f"<b>NÃO volta a ser usado</b>, e isso é de propósito. Número que já foi "
            f"enviado à prefeitura fica gasto: a identificação da declaração é montada "
            f"a partir dele, e reusar o número reusa a identificação — a prefeitura "
            f"responde <b>EL99</b>, que foi o que aconteceu com a 3281 em 08/10/2026. "
            f"A próxima nota sai com o número seguinte.</div>"
            f"<p>Nada foi emitido, nada foi apagado e nenhuma nota foi criada ou "
            f"cancelada — isto mexeu só no controle interno de numeração.</p>"
            f"<p><a class='btn' href='{url_for('.declaracao')}?token={html.escape(token)}'>"
            f"Voltar</a></p>"), mimetype="text/html")

    # Diagnóstico completo: pergunta em todos os lugares e mostra as respostas
    # cruas. É o que se usa quando a nota não aparece em canto nenhum e ninguém
    # sabe de quem é a vez — e serve de prova para levar à prefeitura.
    if request.values.get("diagnostico") == "1":
        try:
            ctx = _worker.preparar(card_id) if card_id else _ctx_minimo()
            ctx["_token"] = _token_prefeitura(ctx["cred"])
            texto = _edps.diagnostico(ctx, id_dps, producao)
        except Exception as e:
            texto = f"Não consegui rodar o diagnóstico: {type(e).__name__}: {e}"
        corpo = (f"<h1>Diagnóstico da declaração</h1>"
                 f"<p class='sub'>O que cada lado respondeu, sem filtro. Pode copiar e "
                 f"mandar para a prefeitura.</p>"
                 f"<div class='card'><pre>{html.escape(texto)}</pre></div>"
                 f"<p><a class='btn' href='{url_for('.declaracao')}?token={html.escape(token)}'>"
                 f"Voltar</a></p>")
        return Response(_doc("Diagnóstico da declaração", corpo), mimetype="text/html")

    buf = io.StringIO()
    try:
        ctx = _worker.preparar(card_id) if card_id else _ctx_minimo()
        res = _edps.consultar(ctx, id_dps, _token_prefeitura(ctx["cred"]), producao)
    except _edps.DeclaracaoRecusada as e:
        # O desfecho mais tranquilo dos três, e o que vinha disfarçado de
        # "não consegui consultar": não existe nota, e o próprio manual diz que a
        # mesma declaração pode ser reenviada com a correção.
        #
        # Marcar aqui não é detalhe de registro: enquanto a declaração fica como
        # "aguardando", ela SEGURA o número dela, e a numeração pula esse número
        # para sempre. Recusada quer dizer que não existe nota — o número volta a
        # estar livre. A emissão já marcava; esta tela não marcava, e é por ela
        # que se descobre a recusa que chegou tarde.
        try:
            _decl.marcar_recusada(ctx["gc"].open_by_key(_worker.ID_PROC),
                                  id_dps, e.motivos)
        except Exception:
            pass
        return Response(_pagina_recusa(numero_esperado, e.motivos), mimetype="text/html")
    except _edps.AindaProcessando as e:
        return Response(_pagina_declaracao(
            token, id_dps, card_id,
            aviso=f"A nota {numero_esperado or ''} ainda NÃO ficou pronta.\n\n{e}",
            link_diagnostico=(f"{url_for('.declaracao')}?token={html.escape(token)}"
                              f"&id_dps={html.escape(id_dps)}&card_id={html.escape(card_id)}"
                              f"&ambiente={'producao' if producao else 'homologacao'}"
                              f"&diagnostico=1")),
            mimetype="text/html")
    except Exception as e:
        return Response(_pagina_declaracao(
            token, id_dps, card_id,
            aviso=f"Não consegui consultar: {type(e).__name__}: {e}"), mimetype="text/html")

    numero, chave, data_iso = res["numero"], res["chave"], res["data_iso"]
    if not card_id:
        corpo = (f"<h1>A nota SAIU</h1>"
                 f"<div class='ok'>A declaração virou a nota <b>{html.escape(numero)}</b>, "
                 f"emitida em {html.escape(data_iso)}.</div>"
                 f"<div class='card'><b>Chave de acesso</b>"
                 f"<div style='font:14px monospace;word-break:break-all'>{html.escape(chave)}</div></div>"
                 f"<div class='warn'>Falta terminar o serviço: a planilha, o Omie, o card, o "
                 f"Drive e os avisos <b>não</b> foram feitos, porque a emissão não chegou até "
                 f"lá. Informe o número do card e consulte de novo — aí eu termino tudo.</div>")
        return Response(_doc("A nota saiu", corpo), mimetype="text/html")

    nota_path = os.path.join(_DIR, f"NFSe_{numero}.xml")
    try:
        with open(nota_path, "w", encoding="utf-8") as fh:
            fh.write(res["xml_nacional"])
    except Exception:
        pass
    try:
        with contextlib.redirect_stdout(buf):
            # Mesma trava de valor das outras duas telas. Aqui o risco é menor (a
            # nota acabou de sair e o card ainda não concluiu), mas consultar uma
            # declaração antiga, de card já concluído, cai no mesmo problema: o
            # recálculo sai do card com os campos de entrada limpos.
            divs = _conf.divergencias(ctx["r"], res["xml_nacional"]) if ctx.get("r") else []
            if divs:
                print(">>> NÃO GRAVEI NADA. O que o card calcula hoje não é o que a nota "
                      "destacou:\n    " + "\n    ".join(divs) +
                      "\n    A causa quase sempre é a conclusão anterior ter limpado os "
                      "campos de entrada do card (Valor BDI diferenciado, valor parcial, "
                      "alíquotas). Repreencha o campo que falta no card e use a tela "
                      "\"Nota emitida no portal\" com o XML desta nota.")
            else:
                _concluir.concluir(card_id, numero, "", data_iso, nota_path, ctx=ctx,
                                   nacional=True, chave_nacional=chave, id_dps=id_dps)
    except Exception as e:
        buf.write(f"\n>>> ERRO no concluir: {type(e).__name__}: {e}")
    try:
        _decl.marcar_concluida(ctx["gc"].open_by_key(_worker.ID_PROC), id_dps,
                               numero, chave)
    except Exception as e:
        buf.write(f"\n>>> AVISO: não consegui marcar a declaração como concluída "
                  f"({type(e).__name__}: {e}). Os efeitos acima já foram feitos.")

    rid = uuid.uuid4().hex
    _RESULTADOS[rid] = {"numero": numero, "codigo": "", "data": data_iso,
                        "log": buf.getvalue(), "card_id": card_id, "prox": None,
                        "sub": None, "chave": chave, "ensaio": False}
    return redirect(url_for(".resultado", id=rid, token=token))


def _ctx_minimo() -> dict:
    """Certificado e credenciais, sem card — para consultar sem precisar do Pipefy."""
    from credenciais import cliente_gspread, ler_credenciais
    from el_nfse_abrasf import carregar_certificado_auto
    gc = cliente_gspread()
    cred = ler_credenciais(gc)
    senha = (cred.get("CERTIFICADO_SENHA") or os.getenv("EMISSAO_NF_CERTIFICADO_SENHA") or "")
    chave_pem, cert_pem = carregar_certificado_auto(senha, _worker.CERT_PATH)
    return {"gc": gc, "cred": cred, "chave_pem": chave_pem, "cert_pem": cert_pem}


def _pagina_declaracao(token, id_dps, card_id, aviso="", abertas=None, erro_lista="",
                       link_diagnostico=""):
    t = html.escape(token)
    numero, _ano = _edps.numero_da_declaracao(id_dps) if id_dps else ("", "")
    box = (f"<div class='warn'><pre style='background:none;color:inherit;padding:0;"
           f"white-space:pre-wrap'>{html.escape(aviso)}</pre></div>") if aviso else ""
    if link_diagnostico:
        box += (f"<p><a class='btn' href='{link_diagnostico}'>Diagnóstico completo "
                f"desta declaração</a></p>"
                f"<p class='sub'>Pergunta em todos os lugares — prefeitura e plataforma "
                f"nacional — e mostra as respostas cruas. Use quando a nota não aparece "
                f"em canto nenhum: ele diz de quem é a vez, e serve de prova.</p>")

    # A lista do que está em aberto é o que dispensa guardar a identificação. Sem
    # ela, a pessoa só chega aqui se tiver anotado 45 caracteres — e em 07/10/2026
    # a identificação foi reencontrada no portal da prefeitura, não aqui.
    if erro_lista:
        lista = (f"<div class='warn'>Não consegui ler a lista de declarações em "
                 f"aberto: {html.escape(erro_lista)}. Dá para conferir pela "
                 f"identificação, no formulário abaixo.</div>")
    elif abertas:
        linhas = ""
        for d in abertas:
            link = (f"{url_for('.declaracao')}?token={t}&id_dps={html.escape(d['id_dps'])}"
                    f"&card_id={html.escape(d['card_id'])}&ambiente={html.escape(d['ambiente'] or 'producao')}")
            amb = "" if (d["ambiente"] or "producao") == "producao" else " <b>(ensaio)</b>"
            # Declaração parada há horas não é fila: dizer "espere" para ela
            # manda a pessoa esperar por algo que não vai acontecer sozinho.
            if d.get("travada"):
                horas = int(d.get("horas_aberta") or 0)
                marca = (f"<br><span style='color:#a32118'><b>Parada há {horas}h</b> — "
                         f"isto já não é fila. Rode o diagnóstico e fale com a "
                         f"prefeitura.</span>")
            else:
                marca = ""
            # Só na parada: oferecer isto numa declaração que ainda está na
            # fila convidaria a encerrar uma nota que talvez exista.
            liberar = ""
            if d.get("travada"):
                liberar = (f" &nbsp;<a href='{link}&encerrar=1' "
                           f"onclick=\"return confirm('Isto marca a declaração como "
                           f"RECUSADA e tira ela da lista. O numero {d['numero']} NAO "
                           f"volta a ser usado - numero ja enviado fica gasto. Use "
                           f"apenas se o portal da prefeitura mostrar esta declaracao "
                           f"como recusada ou processada com erros. Confirma?')\">"
                           f"encerrar (o número não volta)</a>")
            linhas += (f"<li style='margin:8px 0'>Nota <b>{html.escape(d['numero'])}</b> — "
                       f"obra {html.escape(d['obra'] or '?')}, medição "
                       f"{html.escape(d['med'] or '?')} — enviada em "
                       f"{html.escape(d['enviada_em'])}{amb}{marca}<br>"
                       f"<a class='btn' style='padding:6px 12px;font-size:13px' "
                       f"href='{link}'>Conferir esta</a>"
                       f" &nbsp;<a href='{link}&diagnostico=1'>diagnóstico</a>"
                       f"{liberar}</li>")
        lista = (f"<div class='card'><b>Declarações em aberto ({len(abertas)})</b>"
                 f"<ul style='padding-left:18px'>{linhas}</ul>"
                 f"<p class='sub'>São as que a prefeitura aceitou e ainda não viraram "
                 f"nota. Clicar aqui não emite nada.</p></div>")
    elif abertas is not None:
        lista = ("<div class='ok'>Nenhuma declaração em aberto — tudo o que foi "
                 "enviado já virou nota ou foi recusado.</div>")
    else:
        lista = ""
    return _doc("Conferir declaração", f"""
      <h1>Conferir declaração{(' — nota ' + html.escape(numero)) if numero else ''}</h1>
      <p class='sub'>Use esta tela quando a emissão disse que a prefeitura
      <b>aceitou</b> a declaração mas a nota não ficou pronta na hora. Ela pergunta à
      prefeitura se a nota saiu — e <b>não emite nada</b>, nem aqui nem por engano.</p>
      <div class='err'><b>Enquanto não souber a resposta, não emita de novo.</b> Se a
      nota já existe, emitir outra cria a segunda nota do mesmo serviço — e nota
      emitida não se apaga.</div>
      {box}
      {lista}
      <div class='card'>
        <form method='post' action='{url_for('.declaracao')}'>
          <label class='lbl'>Identificação da declaração (começa com DPS, 45 caracteres):
            <input name='id_dps' value='{html.escape(id_dps)}' style='width:100%;box-sizing:border-box;
                   padding:8px;border:1px solid #c8d0da;border-radius:6px;font:13px monospace'></label>
          <label class='lbl'>Número do card no Pipefy
            <span class='sub'>— com ele, se a nota tiver saído eu <b>termino o serviço</b>:
            planilha, Omie, card, Drive e avisos. Sem ele, só respondo se a nota saiu.</span>
            <input name='card_id' value='{html.escape(card_id)}' style='padding:8px;
                   border:1px solid #c8d0da;border-radius:6px'></label>
          <label class='lbl'>Onde a nota foi emitida:
            <select name='ambiente' style='padding:8px;border:1px solid #c8d0da;border-radius:6px'>
              <option value='producao'>Produção (nota de verdade)</option>
              <option value='homologacao'>Homologação (ensaio)</option>
            </select></label>
          <input type='hidden' name='token' value='{t}'>
          <button type='submit'>Consultar a prefeitura</button>
        </form>
        <p class='sub'>Pode repetir quantas vezes quiser: consultar não cria nada, e o
        passo que termina o serviço tem trava contra fazer duas vezes.</p>
      </div>""")


@bp.route("/diag", methods=["GET"])
def diag():
    if not _token_ok():
        return Response(_pagina_erro("Acesso não autorizado."), status=403, mimetype="text/html")
    b64 = os.getenv("EMISSAO_NF_CERTIFICADO_P12_BASE64") or os.getenv("CERTIFICADO_P12_BASE64") or ""
    # O token da prefeitura passou a ser essencial: é ele que autentica o canal
    # da emissão no modelo nacional. Sem ele, nenhuma nota sai.
    #
    # ATENÇÃO ao ler o que vem abaixo: o token DA PREFEITURA e o token DESTE LINK
    # são coisas diferentes. Confundir os dois custou tempo em 07/10/2026, então
    # o diagnóstico passou a dizer os dois, lado a lado, com o que cada um faz.
    _tok_pref, _de_onde = "", ""
    for _n in NOMES_TOKEN_PREFEITURA:
        if (os.getenv(_n) or "").strip():
            _tok_pref, _de_onde = os.getenv(_n).strip(), f"variável de ambiente {_n}"
            break

    # Nomes que existem na aba Credenciais — **só os nomes, nunca os valores**.
    # Serve para achar o token quando ele está lá com outro rótulo.
    _chaves_planilha, _erro_planilha = [], ""
    try:
        from credenciais import cliente_gspread, ler_credenciais
        _cred = ler_credenciais(cliente_gspread())
        _chaves_planilha = sorted(k for k in _cred if k)
        if not _tok_pref:
            for _n in NOMES_TOKEN_PREFEITURA:
                if str(_cred.get(_n) or "").strip():
                    _tok_pref, _de_onde = str(_cred[_n]).strip(), f"aba Credenciais, linha {_n}"
                    break
    except Exception as e:
        _erro_planilha = f"{type(e).__name__}: {e}"

    _tok_link = (os.getenv("EMISSAO_NF_TOKEN") or os.getenv("EMISSAO_TOKEN") or "").strip()
    _candidatos = [k for k in _chaves_planilha
                   if "TOKEN" in k.upper() and "PIPEFY" not in k.upper()]

    linhas = [
        "===== O QUE AUTENTICA O QUÊ (são dois tokens diferentes) =====",
        "",
        "1) TOKEN DE INTEGRAÇÃO DA PREFEITURA — autentica o canal da emissão.",
        "   É gerado no portal do município: Configurações › APIs de Integração.",
        "   Sem ele NENHUMA nota sai, nem em ensaio.",
        f"   Encontrado: {('SIM — ' + _de_onde) if _tok_pref else 'NÃO'}"
        + (f" (termina em ...{_tok_pref[-4:]})" if _tok_pref else ""),
        f"   Nomes procurados: {', '.join(NOMES_TOKEN_PREFEITURA)}",
        "",
        "2) TOKEN DESTE LINK (EMISSAO_NF_TOKEN) — protege o endereço desta tela.",
        "   É nosso, não da prefeitura, e NÃO serve para emitir.",
        f"   Configurado: {'sim' if _tok_link else 'NÃO — a tela está aberta a quem tiver o link'}",
        "",
        f"Ambiente: {'PRODUÇÃO (nota com validade fiscal)' if _producao_permitida() else 'HOMOLOGAÇÃO (travado por EMISSAO_NF_AMBIENTE)'}",
        "",
        "----- Nomes que existem na aba Credenciais (só os NOMES) -----",
        (f"  erro ao ler a planilha: {_erro_planilha}" if _erro_planilha else
         (f"  com 'TOKEN' no nome: {', '.join(_candidatos) or '(nenhum)'}\n"
          f"  todos os {len(_chaves_planilha)}: {', '.join(_chaves_planilha)}")),
        "",
        f"EMISSAO_NF_CERTIFICADO_P12_BASE64 definida: {'sim' if b64 else 'NÃO'}"
        + (f" (tamanho do texto: {len(b64)} chars)" if b64 else ""),
        f"EMISSAO_NF_CERTIFICADO_SENHA definida: "
        f"{'sim' if (os.getenv('EMISSAO_NF_CERTIFICADO_SENHA') or os.getenv('CERTIFICADO_SENHA')) else 'NÃO'}",
        "",
        "Resultado do teste de carregamento:",
        _diag_cert(),
    ]
    # --- Google Drive: qual service account + personificação ---
    import json as _json
    from base64 import b64decode as _b64d
    sa_email = sa_cid = "?"
    try:
        _info = _json.loads(_b64d(os.getenv("GOOGLE_CREDENTIALS_BASE64", "")).decode("utf-8"))
        sa_email = _info.get("client_email", "?")
        sa_cid = _info.get("client_id", "?")
    except Exception as e:
        sa_email = f"(erro ao ler GOOGLE_CREDENTIALS_BASE64: {e})"
    _imp = os.getenv("EMISSAO_NF_DRIVE_IMPERSONAR", "contato@bwsconstrucoes.com.br")
    linhas += [
        "",
        "----- Google Drive -----",
        f"Service account (client_email): {sa_email}",
        f"Client ID (este é o número a autorizar na DWD): {sa_cid}",
        f"Personificando: {_imp or '(vazio = sem personificação / modo Drive Compartilhado)'}",
    ]
    corpo = "<h1>Diagnóstico</h1><pre>" + html.escape("\n".join(linhas)) + "</pre>"
    return Response(_doc("Diagnóstico", corpo), mimetype="text/html")


def _ids_da_nota(xml_texto: str):
    """Extrai (numero, codigo_verificacao, data_iso, nacional, chave) do XML colado.

    Aceita os DOIS formatos, e é de propósito: as notas antigas no Drive estão no
    modelo ABRASF, e as emitidas a partir de 07/10/2026 estão no nacional. Esta
    tela é justamente a que se usa quando algo deu errado — ela não pode exigir
    que a pessoa saiba em que modelo a nota foi emitida.
    """
    import xml.etree.ElementTree as _ET
    root = _ET.fromstring(xml_texto.encode("utf-8"))
    for el in root.iter():                       # remove namespace p/ os find funcionarem
        if isinstance(el.tag, str) and "}" in el.tag:
            el.tag = el.tag.split("}", 1)[1]

    # modelo NACIONAL: a nota tem infNFSe, com o número em nNFSe e a chave no Id
    inf_nac = root.find(".//infNFSe")
    if inf_nac is not None:
        def _tn(tag):
            e = inf_nac.find(tag)
            return (e.text or "").strip() if e is not None else ""
        chave = (inf_nac.get("Id") or "").replace("NFS", "")
        return _tn("nNFSe"), "", _tn("dhProc")[:10], True, chave

    # modelo ANTIGO (ABRASF)
    inf = root.find(".//InfNfse")
    if inf is None:
        return "", "", "", False, ""
    def _txt(tag):
        e = inf.find(tag)
        return (e.text or "").strip() if e is not None else ""
    data = _txt("DataEmissao")
    return _txt("Numero"), _txt("CodigoVerificacao"), (data[:10] if data else ""), False, ""


def _pagina_recuperar(token, card_id="", nota_sub=""):
    t = html.escape(token)
    _ci, _ns = html.escape(str(card_id or "")), html.escape(str(nota_sub or ""))
    return _doc("Recuperar entrega", f"""
      <h1>Recuperar entrega de nota já emitida</h1>
      <div class='card'>
        <p class='sub'>Para notas emitidas cujos documentos não subiram ao Drive (ex.: falha de
        credencial). NÃO refaz Notas BWS / Omie / slots — só a entrega (Drive + links + Descrição).
        É idempotente, pode repetir.</p>
        <form method='post' action='{url_for('.recuperar')}'>
          <label class='lbl'>card_id (Pipefy):
            <input name='card_id' value='{_ci}' style='padding:8px;border:1px solid #c8d0da;border-radius:6px'></label>
          <label class='lbl'>XML da NFS-e (baixe no portal da prefeitura e cole aqui):</label>
          <textarea name='xml' rows='12' placeholder='<?xml ...><CompNfse>...'></textarea>
          <label class='lbl'>Nº da nota substituída (opcional — só se esta nota substituiu outra
            que você cancelou/substituiu manualmente no portal):
            <input name='nota_substituida' value='{_ns}' placeholder='ex.: 3352 ou 2600000003352'
                   style='padding:8px;border:1px solid #c8d0da;border-radius:6px'></label>
          <p class='sub' style='margin:-8px 0 12px'>Pode escrever o número curto (3352) ou o
            longo (2600000003352) — os dois encontram a mesma nota. <b>Preencher este campo já
            cancela a nota antiga</b> nos três lugares (slot do card, planilha 'Notas BWS' e
            número no título do Omie), com ou sem a caixa "concluir completo" abaixo. O
            resultado de cada um dos três aparece em destaque no fim.</p>
          <label class='lbl'><input type='checkbox' name='reenviar_whatsapp'> reenviar WhatsApp
            (deixe DESMARCADO — já foi enviado na emissão)</label>
          <label class='lbl'><input type='checkbox' name='completo'> rodar <b>concluir completo</b>
            (marque SÓ se a nota foi emitida mas NÃO rodou bookkeeping — ex.: erro no concluir,
            ou substituição manual. Faz Notas BWS + Omie + slots + entrega. Tem trava
            anti-duplicação.)</label>
          <label class='lbl'><input type='checkbox' name='ignorar_divergencia'>
            <b>gravar mesmo divergindo</b> (deixe DESMARCADO. Com "concluir completo", os
            valores são conferidos contra o XML da nota antes de gravar: divergindo, nada é
            gravado, porque iria retenção errada para o Omie. Marque só depois de ler a
            divergência e decidir que quer gravar assim.)</label>
          <input type='hidden' name='token' value='{t}'>
          <button type='submit'>Reprocessar entrega</button>
        </form>
      </div>""")


@bp.route("/recuperar", methods=["GET", "POST"])
def recuperar():
    if not _token_ok():
        return Response(_pagina_erro("Acesso não autorizado."), status=403, mimetype="text/html")
    token = request.values.get("token", "")
    if request.method == "GET":
        return Response(_pagina_recuperar(token,
                                          (request.args.get("card_id") or "").strip(),
                                          _so_num(request.args.get("nota_substituida"))),
                        mimetype="text/html")

    card_id = (request.form.get("card_id") or "").strip()
    xml_texto = (request.form.get("xml") or "").strip()
    zap = request.form.get("reenviar_whatsapp") == "on"
    completo = request.form.get("completo") == "on"
    forcar_valores = request.form.get("ignorar_divergencia") == "on"
    nota_sub = _so_num(request.form.get("nota_substituida"))
    if not card_id or not xml_texto:
        return Response(_pagina_erro("Informe o card_id e cole o XML da nota."), mimetype="text/html")
    try:
        numero, codigo, data_iso, eh_nacional, chave_nac = _ids_da_nota(xml_texto)
    except Exception as e:
        return Response(_pagina_erro(f"XML inválido: {e}"), mimetype="text/html")
    if not numero:
        return Response(_pagina_erro(
            "Não encontrei o número da NFS-e no XML. Esperava achar <b>nNFSe</b> (modelo "
            "nacional, das notas de 07/10/2026 em diante) ou <b>InfNfse/Numero</b> (modelo "
            "antigo). Confira se colou o XML completo da nota."), mimetype="text/html")

    tmp = os.path.join(_DIR, f"recuperar_{numero}.xml")
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(xml_texto)
    buf = io.StringIO()
    info_sub = None
    divergencias = []
    # ⚠️ **Os três passos abaixo têm cada um o seu try, e a ordem importa.**
    # Em 09/11/2026 o cancelamento da nota antiga não aconteceu porque ele estava
    # DENTRO do `if completo:` e DENTRO do mesmo try do concluir: bastava o dono
    # não marcar "completo", ou o concluir levantar no meio, para a nota antiga
    # continuar valendo no card, na planilha e no Omie — em silêncio. Agora o
    # cancelamento roda SEMPRE que o nº da nota substituída foi informado, e nada
    # que falhe antes dele o impede de rodar.
    try:
        with contextlib.redirect_stdout(buf):
            print(f">>> XML reconhecido como modelo "
                  f"{'NACIONAL (DPS)' if eh_nacional else 'antigo (ABRASF)'}.")

            # [1] o card, necessário tanto para o concluir quanto para cancelar a antiga
            ctx_sub = None
            if nota_sub or completo:
                try:
                    ctx_sub = _worker.preparar(card_id)
                except Exception as e:
                    buf.write(f"\n>>> ERRO ao carregar o card {card_id}: "
                              f"{type(e).__name__}: {e}")

            # [2] bookkeeping da nota NOVA (não impede o passo [3] se falhar)
            if completo:
                # ⚠️ TRAVA DE VALOR. O concluir grava as retenções no Omie e na
                # planilha a partir de um RECÁLCULO do card — e a conclusão
                # anterior limpou os campos de entrada dele (BDI diferenciado,
                # valor parcial, alíquotas). Numa nota que já concluiu uma vez, o
                # recálculo sai errado e ninguém vê. Então confere-se contra o
                # XML, que é o documento, antes de escrever.
                if ctx_sub is None:
                    buf.write("\n>>> NÃO GRAVEI nada da nota nova: o card não carregou "
                              "(veja o erro acima). Sem o card não há como conferir os "
                              "valores contra o XML, e gravar sem conferir é o que levou "
                              "retenção errada ao Omie antes.")
                elif forcar_valores:
                    buf.write("\n>>> ATENÇÃO: \"gravar mesmo divergindo\" marcado — os valores "
                              "do card NÃO foram conferidos contra o XML.")
                else:
                    if not _conf.conferivel(xml_texto):
                        buf.write("\n>>> AVISO: o XML não traz os valores da nota, então "
                                  "NÃO deu para conferir o que o card calcula contra o que "
                                  "foi emitido. Confira na mão a retenção que foi para o "
                                  "Omie.")
                    try:
                        divergencias = _conf.divergencias(ctx_sub["r"], xml_texto)
                    except Exception as e:
                        buf.write(f"\n>>> AVISO: não deu para conferir os valores do card "
                                  f"contra o XML ({type(e).__name__}: {e}) — segui em frente.")
                    if divergencias:
                        buf.write("\n>>> NÃO GRAVEI: o que o card calcula hoje não é o que a "
                                  "nota destacou.\n    " + "\n    ".join(divergencias))

                # nota emitida sem bookkeeping: roda o concluir inteiro (tem trava ja_existe)
                if ctx_sub is not None and not divergencias:
                    try:
                        _concluir.concluir(card_id, numero, codigo, data_iso, tmp, ctx=ctx_sub,
                                           nota_substituida=(nota_sub or None),
                                           nacional=eh_nacional, chave_nacional=chave_nac)
                    except Exception as e:
                        buf.write(f"\n>>> ERRO no concluir completo: {type(e).__name__}: {e}")
            else:
                try:
                    _compl.completar(card_id, numero, codigo, data_iso, tmp,
                                     enviar_whatsapp=zap, discriminacao="",
                                     nacional=eh_nacional)
                except Exception as e:
                    buf.write(f"\n>>> ERRO na entrega: {type(e).__name__}: {e}")

            # [3] substituição manual: cancela a nota antiga (card + planilha + Omie)
            if nota_sub and ctx_sub is not None:
                info_sub = _efeitos_substituicao(ctx_sub, nota_sub, numero, buf)
            elif nota_sub:
                info_sub = {"numero_antigo": nota_sub,
                            "card": "não tentado — o card não carregou (veja o log)",
                            "planilha": "não tentado — o card não carregou (veja o log)",
                            "omie": "não tentado — o card não carregou (veja o log)",
                            "ok_card": False, "ok_planilha": False, "ok_omie": False}
    except Exception as e:
        buf.write(f"\n>>> ERRO: {type(e).__name__}: {e}")
    finally:
        try:
            os.unlink(tmp)
        except OSError:
            pass

    modo = "concluir completo" if completo else "entrega"
    cabeca = (f"<div class='ok'>Reprocessado — card {html.escape(card_id)}, "
              f"código {html.escape(codigo)}, emissão {html.escape(data_iso)}.</div>")
    if divergencias:
        itens = "".join(f"<li>{html.escape(d)}</li>" for d in divergencias)
        cabeca = (
            "<div class='err'><b>⚠️ NADA foi gravado da nota nova — os valores não "
            "batem com o XML.</b><br>O card, recalculado agora, produz uma nota "
            "diferente da que foi emitida. Gravar assim escreveria retenção errada "
            "no título do Omie e na planilha.</div>"
            f"<div class='card'><b>O que divergiu</b><ul>{itens}</ul>"
            "<p class='sub'>A causa quase sempre é a mesma: <b>a conclusão anterior "
            "limpou os campos de entrada do card</b> (BDI diferenciado, valor parcial, "
            "alíquotas), então o recálculo sai do card vazio. O caminho é repreencher "
            "no card o campo que falta — normalmente o <b>Valor BDI diferenciado</b> — "
            "e rodar esta tela de novo. Se os valores do XML estiverem certos e você "
            "quiser gravar assim mesmo, marque <b>\"gravar mesmo divergindo\"</b> no "
            "formulário.</p></div>")
    corpo = (f"<h1>Recuperação da NF {html.escape(numero)} ({modo})</h1>"
             + cabeca
             + _painel_substituicao(info_sub) +
             f"<div class='card'><b>Log</b><pre>{html.escape(buf.getvalue())}</pre></div>"
             "<p class='sub'>Confira no log se cada passo concluiu sem ERRO.</p>")
    return Response(_doc("Recuperação", corpo), mimetype="text/html")


def _rodar_nacional() -> str:
    """Roda o job nacional uma vez (protegido por lock). Devolve o log."""
    if not _NAC_LOCK.acquire(blocking=False):
        return "(job nacional já em execução — pulei esta chamada)"
    buf = io.StringIO()
    try:
        import job_nacional
        with contextlib.redirect_stdout(buf):
            job_nacional.rodar()
    except Exception as e:
        buf.write(f"\n>>> ERRO job nacional: {type(e).__name__}: {e}")
    finally:
        _NAC_LOCK.release()
    return buf.getvalue()


# A busca nacional em segundo plano (que rodava em 60s/180s/300s depois de
# emitir) foi removida em 07/10/2026: ela existia porque a nota nacional saía
# minutos depois da municipal. Agora a emissão JÁ acontece pelo nacional e a
# chave vem na resposta — não há o que ficar procurando. A busca MANUAL
# (/emissao/nacional) continua, para as notas emitidas antes dessa data.


@bp.route("/nacional", methods=["GET"])
def nacional():
    if not _token_ok():
        return Response(_pagina_erro("Acesso não autorizado."), status=403, mimetype="text/html")
    log = _rodar_nacional()
    corpo = ("<h1>Busca nacional (manual)</h1>"
             "<p class='sub'>Roda o job que casa as notas pendentes com o ADN e fecha a parte nacional "
             "(DANFSe + chave + QR + 3º link na Descrição). Pode repetir — é idempotente.</p>"
             f"<div class='card'><b>Log</b><pre>{html.escape(log)}</pre></div>")
    return Response(_doc("Busca nacional", corpo), mimetype="text/html")


@bp.route("/regerar", methods=["GET"])
def regerar():
    """Regrava os PDFs (DANFSe nacional + municipal) de notas JÁ concluídas — útil
    depois de corrigir o layout. Sobe com o mesmo nome: mesmo link, sem duplicar."""
    if not _token_ok():
        return Response(_pagina_erro("Acesso não autorizado."), status=403, mimetype="text/html")
    brutos = (request.values.get("numeros") or "").replace(";", ",").replace(" ", ",")
    numeros = [n for n in (_so_num(x) for x in brutos.split(",")) if n]
    t = html.escape(request.values.get("token", ""))
    if not numeros:
        corpo = f"""
          <h1>Regravar PDFs de notas já emitidas</h1>
          <div class='card'>
            <p class='sub'>Informe os números das notas (separados por vírgula). Ele busca o XML
            nacional pela chave (SEFIN) e <b>regera a DANFSe nacional + a NFS-e municipal</b> com o
            layout atual, subindo no Drive com o <b>mesmo nome</b> — mesmo link, sem duplicar nada
            na planilha nem no card. Só funciona para notas com a nacional já concluída
            (chave na aba 'Controle Nacional').</p>
            <form method='get' action='{url_for('.regerar')}'>
              <label class='lbl'>Números das notas:
                <input name='numeros' placeholder='ex.: 3080, 3081, 3082'
                       style='width:100%;box-sizing:border-box;padding:8px;border:1px solid #c8d0da;border-radius:6px'></label>
              <label class='lbl'><input type='checkbox' name='so_nacional'> regerar SÓ a nacional
                (deixe desmarcado para regerar também a municipal)</label>
              <input type='hidden' name='token' value='{t}'>
              <button type='submit'>Regravar</button>
            </form>
          </div>"""
        return Response(_doc("Regravar PDFs", corpo), mimetype="text/html")

    so_nac = request.values.get("so_nacional") == "on"
    buf = io.StringIO()
    try:
        import job_nacional
        with contextlib.redirect_stdout(buf):
            job_nacional.regerar_pdfs(numeros, municipal=not so_nac)
    except Exception as e:
        buf.write(f"\nERRO: {type(e).__name__}: {e}")
    corpo = ("<h1>Regravar PDFs</h1>"
             f"<p class='sub'>Notas: {html.escape(', '.join(numeros))}</p>"
             f"<div class='card'><b>Log</b><pre>{html.escape(buf.getvalue())}</pre></div>")
    return Response(_doc("Regravar PDFs", corpo), mimetype="text/html")


@bp.route("/nacional_chave", methods=["GET"])
def nacional_chave():
    if not _token_ok():
        return Response(_pagina_erro("Acesso não autorizado."), status=403, mimetype="text/html")
    chave = "".join(c for c in (request.values.get("chave") or "") if c.isdigit())
    if not chave:
        t = html.escape(request.values.get("token", ""))
        corpo = f"""
          <h1>Fechar nacional pela chave</h1>
          <div class='card'>
            <p class='sub'>Cole a <b>chave de acesso nacional</b> (50 dígitos) e ele busca o XML
            nacional direto na SEFIN com o certificado — sem captcha, sem esperar o NSU — gera a
            DANFSe, regenera a municipal com a chave e completa os links. A chave aparece no portal
            do município assim que a nota é transmitida.</p>
            <form method='get' action='{url_for('.nacional_chave')}'>
              <label class='lbl'>Chave de acesso nacional (50 dígitos):</label>
              <input type='text' name='chave' placeholder='2304285...' style='width:100%'>
              <input type='hidden' name='token' value='{t}'>
              <button type='submit'>Fechar nacional</button>
            </form>
          </div>"""
        return Response(_doc("Fechar nacional pela chave", corpo), mimetype="text/html")
    buf = io.StringIO()
    try:
        import job_nacional
        with contextlib.redirect_stdout(buf):
            job_nacional.fechar_por_chave(chave)
    except Exception as e:
        buf.write(f"\n>>> ERRO: {type(e).__name__}: {e}")
    corpo = ("<h1>Fechar nacional pela chave</h1>"
             f"<div class='card'><b>Chave:</b> {html.escape(chave)}<pre>{html.escape(buf.getvalue())}</pre></div>")
    return Response(_doc("Fechar nacional pela chave", corpo), mimetype="text/html")


@bp.route("/diag_nacional_chave", methods=["GET"])
def diag_nacional_chave():
    if not _token_ok():
        return Response(_pagina_erro("Acesso não autorizado."), status=403, mimetype="text/html")
    chave = "".join(c for c in (request.values.get("chave") or "") if c.isdigit())
    if not chave:
        t = html.escape(request.values.get("token", ""))
        corpo = f"""
          <h1>Diagnóstico nacional por chave</h1>
          <div class='card'>
            <p class='sub'>Testa, com o certificado da BWS, vários endpoints federais de busca
            POR CHAVE — pra descobrir se dá pra pegar a NFS-e/DANFSe nacional sem captcha e sem
            esperar a distribuição por NSU. Só faz GET (não altera nada).</p>
            <form method='get' action='{url_for('.diag_nacional_chave')}'>
              <label class='lbl'>Chave de acesso nacional (50 dígitos):</label>
              <input type='text' name='chave' placeholder='2304285...' style='width:100%'>
              <input type='hidden' name='token' value='{t}'>
              <button type='submit'>Rodar diagnóstico</button>
            </form>
          </div>"""
        return Response(_doc("Diagnóstico nacional por chave", corpo), mimetype="text/html")
    buf = io.StringIO()
    try:
        import job_nacional
        if request.values.get("modo") == "dps":
            buf.write(job_nacional.diag_dps_chave(chave))
        else:
            buf.write(job_nacional.diag_federal_chave(chave))
    except Exception as e:
        buf.write(f">>> ERRO: {type(e).__name__}: {e}")
    corpo = ("<h1>Diagnóstico nacional por chave</h1>"
             f"<div class='card'><b>Chave:</b> {html.escape(chave)}<pre>{html.escape(buf.getvalue())}</pre></div>")
    return Response(_doc("Diagnóstico nacional por chave", corpo), mimetype="text/html")


@bp.route("/nacional_xml", methods=["GET", "POST"])
def nacional_xml():
    if not _token_ok():
        return Response(_pagina_erro("Acesso não autorizado."), status=403, mimetype="text/html")
    token = request.values.get("token", "")
    if request.method == "GET":
        t = html.escape(token)
        corpo = f"""
          <h1>Fechar nacional pelo XML</h1>
          <div class='card'>
            <p class='sub'>Use quando a nota já existe no nacional (você baixou o XML no portal),
            mas ainda não saiu na distribuição por NSU. Cole o <b>XML nacional</b> e ele fecha a
            pendente na hora — gera a DANFSe, regenera a municipal com a chave e completa os links.</p>
            <form method='post' action='{url_for('.nacional_xml')}'>
              <label class='lbl'>XML nacional (baixado do portal):</label>
              <textarea name='xml' rows='14' placeholder='<?xml ...><NFSe ...>'></textarea>
              <input type='hidden' name='token' value='{t}'>
              <button type='submit'>Fechar nacional</button>
            </form>
          </div>"""
        return Response(_doc("Fechar nacional pelo XML", corpo), mimetype="text/html")

    xml_nac = (request.form.get("xml") or "").strip()
    if not xml_nac:
        return Response(_pagina_erro("Cole o XML nacional."), mimetype="text/html")
    buf = io.StringIO()
    try:
        import job_nacional
        with contextlib.redirect_stdout(buf):
            job_nacional.fechar_por_xml_nacional(xml_nac)
    except Exception as e:
        buf.write(f"\n>>> ERRO: {type(e).__name__}: {e}")
    corpo = ("<h1>Fechar nacional pelo XML</h1>"
             f"<div class='card'><b>Log</b><pre>{html.escape(buf.getvalue())}</pre></div>")
    return Response(_doc("Fechar nacional pelo XML", corpo), mimetype="text/html")


# --------------------------------------------------------------------------- #
# HTML
# --------------------------------------------------------------------------- #
_CSS = """
<style>
 body{font-family:Arial,Helvetica,sans-serif;background:#eef1f4;margin:0;padding:24px;color:#1a2230}
 .wrap{max-width:1000px;margin:0 auto}
 h1{font-size:20px;margin:0 0 4px} .sub{color:#555;margin:0 0 16px}
 .card{background:#fff;border:1px solid #d8dee6;border-radius:8px;padding:16px;margin:0 0 16px}
 .metrics{display:flex;gap:12px;flex-wrap:wrap}
 .metric{flex:1;min-width:160px;background:#f6f8fb;border:1px solid #e1e7ee;border-radius:6px;padding:10px}
 .metric .l{font-size:12px;color:#667} .metric .v{font-size:18px;font-weight:700}
 .err{background:#fdecea;border:1px solid #f5c6c2;color:#a32118;padding:10px;border-radius:6px;margin:6px 0}
 .warn{background:#fff7e6;border:1px solid #ffe1a8;color:#8a5a00;padding:10px;border-radius:6px;margin:6px 0}
 .ok{background:#e9f7ef;border:1px solid #b6e2c6;color:#1a7a3c;padding:10px;border-radius:6px;margin:6px 0}
 textarea{width:100%;box-sizing:border-box;font:13px monospace;padding:8px;border:1px solid #c8d0da;border-radius:6px}
 iframe{width:100%;height:1100px;border:1px solid #d8dee6;border-radius:6px;background:#fff}
 button{background:#1a7a3c;color:#fff;border:0;border-radius:6px;padding:12px 20px;font-size:15px;cursor:pointer}
 button:disabled{background:#9bb;cursor:not-allowed}
 .lbl{display:block;margin:8px 0;font-size:14px}
 pre{background:#0f1620;color:#d5e3f0;padding:12px;border-radius:6px;overflow:auto;font-size:12px}
 a.btn{display:inline-block;background:#1a7a3c;color:#fff;text-decoration:none;padding:10px 18px;border-radius:6px}
</style>
"""


def _doc(titulo, corpo):
    return (f"<!DOCTYPE html><html lang='pt-br'><head><meta charset='utf-8'>"
            f"<meta name='viewport' content='width=device-width, initial-scale=1'>"
            f"<title>{html.escape(titulo)}</title>{_CSS}</head>"
            f"<body><div class='wrap'>{corpo}</div></body></html>")


def _pagina_pedir_card(token):
    t = html.escape(token)
    return _doc("Emissão NFS-e", f"""
      <h1>Emissão de NFS-e · Eusébio/CE</h1>
      <div class='card'>
        <form method='get' action=''>
          <label class='lbl'>ID do card (Pipefy):
            <input name='card_id' style='padding:8px;border:1px solid #c8d0da;border-radius:6px'>
          </label>
          <label class='lbl'>Nº da nota que vai <b>sair de cena</b> — só quando esta nota
            nova entra no lugar de outra (deixe vazio na emissão normal):
            <input name='nota_substituida' placeholder='ex.: 3377 ou 2600000003377'
                   style='padding:8px;border:1px solid #c8d0da;border-radius:6px'>
          </label>
          <input type='hidden' name='token' value='{t}'>
          <button type='submit'>Carregar</button>
        </form>
        <p class='sub'><b>Trocar uma nota por outra começa aqui</b>, preenchendo o campo
        acima. Ao clicar em Emitir, eu confiro os valores e pergunto se é para
        <b>substituir</b> ou para <b>cancelar e emitir nova</b> — e faço as duas pontas:
        a prefeitura e os nossos registros (slot do card, planilha e título do Omie).
        Se a nota não vai ser trocada, deixe o campo vazio.</p>
        <p class='sub'>Ou abra direto com <code>?card_id=NUMERO&amp;token=...</code></p>
      </div>
      <p class='sub' style='text-align:center'>
        <a href='{url_for('.diag')}?token={t}'>Diagnóstico</a> &nbsp;·&nbsp;
        <a href='{url_for('.recuperar')}?token={t}'>Recuperar entrega</a> &nbsp;·&nbsp;
        <a href='{url_for('.regerar')}?token={t}'>Regravar PDFs</a> &nbsp;·&nbsp;
        <a href='{url_for('.declaracao')}?token={t}'>Conferir declaração</a> &nbsp;·&nbsp;
        <a href='{url_for('.manual')}?token={t}'>Nota emitida no portal</a> &nbsp;·&nbsp;
        <a href='{url_for('.planilha')}?token={t}'>Só a linha da planilha</a> &nbsp;·&nbsp;
        <a href='{url_for('.cancelada')}?token={t}'>Nota cancelada no portal</a> &nbsp;·&nbsp;
        <a href='{url_for('.faturamento')}?token={t}'>Base de Faturamento</a> &nbsp;·&nbsp;
        <a href='{url_for('.omie_tributos')}?token={t}'>Tributos no Omie</a>
      </p>""")


def _pagina_recusa(numero, motivos):
    """Página da declaração recusada — a mesma nas duas rotas que podem cair nela.

    Além dos motivos crus, mostra a explicação do manual quando o erro é um dos
    que enganam (ver `emitir_dps.EXPLICACAO_DOS_ERROS`). Texto cru de integração
    manda a pessoa procurar o problema no lugar errado.
    """
    itens = "".join(f"<li>{html.escape(m)}</li>" for m in motivos)
    explicacoes = "".join(
        f"<div class='warn'><pre style='background:none;color:inherit;padding:0;"
        f"white-space:pre-wrap'>{html.escape(x)}</pre></div>"
        for x in _edps.explicar_erros(motivos))
    return _doc("Declaração recusada", (
        f"<h1>A plataforma nacional recusou a declaração</h1>"
        f"<div class='ok'><b>Nenhuma nota foi criada.</b> Pode corrigir e emitir de "
        f"novo.</div>"
        f"<div class='warn'>A nota sairá com um número <b>novo</b>"
        f"{(', e não com o ' + html.escape(numero)) if numero else ''}. O manual da "
        f"prefeitura diz que a declaração recusada pode ser reenviada com a mesma "
        f"identificação, mas em Eusébio isso devolveu <b>EL99</b> em 08/10/2026 — "
        f"número já enviado fica gasto. Buraco na sequência é normal; nota cancelada "
        f"faz o mesmo.</div>"
        f"<div class='card'><b>O que ela recusou</b><ul>{itens}</ul></div>"
        f"{explicacoes}"
        f"<p class='sub'>Se o motivo não estiver claro, me mande este texto — os "
        f"códigos de erro dela são documentados.</p>"))


def _pagina_erro(msg):
    """Erro para a pessoa ler. O texto é ESCAPADO, porque quase sempre vem de uma
    exceção ou de uma resposta de fora — e aí qualquer marcação dentro dele seria
    coisa que não controlamos."""
    return _doc("Erro", f"<h1>Emissão de NFS-e</h1><div class='err'>{html.escape(msg)}</div>")


def _pagina_explicacao(msg_html):
    """Igual à de erro, mas para texto que NÓS escrevemos, com negrito e
    parágrafos. Separada de propósito: a diferença entre as duas é escapar ou
    não, e isso não pode depender de quem lembra de passar um parâmetro."""
    return _doc("Emissão de NFS-e",
                f"<h1>Emissão de NFS-e</h1><div class='warn'>{msg_html}</div>")


def _pagina_erro_diag(msg, diag):
    return _doc("Erro", f"<h1>Emissão de NFS-e</h1><div class='err'>{html.escape(msg)}</div>"
                f"<div class='card'><b>Resposta crua da prefeitura (para diagnóstico)</b>"
                f"<pre>{html.escape(diag)}</pre></div>")


def _render_pagina(ctx, card_id, token, nota_sub="", tm_over="", val_over=None, serie_sub="1"):
    card, obra, r = ctx["card"], ctx["obra"], ctx["r"]
    prox = ctx["prox"]
    val = _val.checar(card, r, ignorar_numero=nota_sub or None)
    discr_atual = getattr(ctx.get("dados_rps"), "discriminacao", "") or ""

    # substituição (opcional, via ?nota_substituida=NNN)
    slot_old = _sub.localizar_slot_por_numero(card, nota_sub) if nota_sub else None
    sub_ok = (not nota_sub) or bool(slot_old)
    sub_banner = sub_hidden = sub_bloqueio = ""
    if nota_sub and slot_old:
        _si = {_so_num(x["numero"]): x for x in _val.slots_preenchidos(card)}
        _vo = _si.get(nota_sub, {}).get("valor")
        _vt = f" (R$ {_val.brl(_vo)})" if _vo is not None else ""
        # ⚠️ O banner já PROMETEU o que o botão não fazia, e já EXPLICOU dois
        # caminhos para a pessoa navegar à mão. As duas versões foram cobradas
        # (17/11/2026). Agora ele diz o que o botão realmente faz: perguntar uma
        # vez o que fazer no portal, e cuidar do resto.
        _aj = ctx.get("valor_ajustado")
        _nota_aj = ""
        if _aj:
            _nota_aj = (
                "<div style='background:#fff;border:1px solid #e08600;border-radius:6px;"
                "padding:10px;margin-top:10px'>"
                f"💡 <b>O valor desta nota foi ajustado pelo card.</b> A NF "
                f"{html.escape(str(nota_sub))} era de R$ {_val.brl(_aj['antiga'])}, e o "
                f"<b>Valor da Medição do card comporta R$ {_val.brl(_aj['cabe'])}</b> — "
                f"então esta nota está calculada em <b>R$ {_val.brl(_aj['usado'])}</b>. "
                "Se não é isso que você quer, digite o valor no campo "
                "<i>Valor da nota</i>, abaixo, e clique em Recalcular.</div>")
        sub_banner = ("<div style='background:#fde7c2;border:2px solid #e08600;color:#7a4a00;"
                      "padding:14px;border-radius:8px;margin:0 0 16px;font-size:15px'>"
                      f"🔁 <b>ESTA NOTA SUBSTITUI A NF {html.escape(str(nota_sub))}</b>"
                      f"{_vt} (slot <b>{slot_old}</b>). O teto abaixo já desconsidera ela."
                      "<br><br>Ao clicar em <b>Emitir</b>, eu confiro os valores e te digo "
                      "o que fazer com ela no <b>portal da prefeitura</b> — cancelar ou "
                      "substituir, conforme o valor. Essa é a única parte que é sua, "
                      "porque o portal pede o seu login. O resto é meu: marcar o slot como "
                      "<b>Cancelada</b>, escrever CANCELADA na planilha e trocar o número "
                      "no título do Omie."
                      f"{_nota_aj}</div>")
        sub_hidden = f"<input type='hidden' name='nota_substituida' value='{html.escape(str(nota_sub))}'>"
    elif nota_sub and not slot_old:
        sub_bloqueio = (f"<div class='err'>🚫 SUBSTITUIÇÃO: a NF {html.escape(str(nota_sub))} não foi "
                        "encontrada nos slots A–E deste card. Confira o número no parâmetro "
                        "'nota_substituida' do link.</div>")

    # espelho (HTML completo) embutido num iframe isolado
    try:
        espelho = _preview.montar_preview_html(card, obra, r, prox, prox, ctx.get("ibge"),
                                               tomador_end=ctx.get("end_tom"),
                                               discriminacao_override=discr_atual)
    except Exception as e:
        espelho = f"<p>Não foi possível montar o espelho: {html.escape(str(e))}</p>"
    iframe = f"<iframe srcdoc=\"{html.escape(espelho, quote=True)}\"></iframe>"

    # cabeçalho + métricas
    cab = (f"<h1>Emissão de NFS-e · Eusébio/CE</h1>"
           f"<p class='sub'>Obra <b>{html.escape(str(card.get('codigo_obra','')))}</b> · "
           f"Medição <b>{html.escape(str(card.get('numero_medicao','')))}</b> · "
           f"Nº esperado <b>{html.escape(str(prox))}</b></p>")
    metrics = (f"<div class='metrics'>"
               f"<div class='metric'><div class='l'>Valor da Medição (teto)</div>"
               f"<div class='v'>R$ {_val.brl(val['cap'])}</div></div>"
               f"<div class='metric'><div class='l'>Já emitido (válidas)</div>"
               f"<div class='v'>R$ {_val.brl(val['ja_valido'])}</div></div>"
               f"<div class='metric'><div class='l'>Esta nota</div>"
               f"<div class='v'>R$ {_val.brl(val['atual'])}</div></div>"
               f"<div class='metric'><div class='l'>Saldo após esta nota</div>"
               f"<div class='v'>R$ {_val.brl(val['cap'] - val['total'])}</div></div></div>")

    alertas = "".join(f"<div class='err'>🚫 {html.escape(b)}</div>" for b in val["bloqueios"])
    alertas += "".join(f"<div class='warn'>⚠️ {html.escape(a)}</div>" for a in val["avisos"])
    if not ctx.get("assinado"):
        alertas += ("<div class='err'>⚠️ XML não assinado — emissão bloqueada.<br><b>Motivo:</b> "
                    + html.escape(_diag_cert()) + "</div>")

    alertas += sub_bloqueio
    pode = val["ok"] and ctx.get("assinado") and sub_ok

    # seletor de Conta p/ Pagamento — reescreve a linha na discriminação (que é o corpo emitido).
    _opts_conta = "".join(f"<option value='{html.escape(c)}'>{html.escape(c)}</option>"
                          for c in CONTAS_PAGAMENTO)
    _conta_hint = ("  <span style='color:#b35900;font-weight:bold'>— substituição: o card não traz a "
                   "conta, escolha aqui (vai na discriminação)</span>" if nota_sub else "")
    # JS como string normal (NÃO f-string): troca a linha 'Conta p/ Pagamento:' no textarea.
    # Usa replace com regex (.* para no fim da linha) — sem precisar de \n.
    _script_conta = (
        "<script>function _aplicarConta(sel){"
        "if(!sel.value)return;"
        "var ta=document.querySelector(\"textarea[name='discriminacao']\");"
        "if(!ta)return;"
        "ta.value=ta.value.replace(/Conta p\\/ Pagamento:.*/, 'Conta p/ Pagamento: '+sel.value);"
        "}</script>"
    )

    # controles exclusivos da substituição: Tipo de Medição + Valor (recarregam e recalculam)
    if nota_sub:
        _tm_sem = " selected" if "SEM DEDUCAO" in (tm_over or "").upper() else ""
        _tm_nor = " selected" if (tm_over or "").upper() == "NORMAL" else ""
        _ss_0 = " selected" if str(serie_sub).strip() == "0" else ""
        _ss_1 = " selected" if str(serie_sub).strip() != "0" else ""
        _val_disp = _val.brl(ctx["r"].valor_total)
        _controles_sub = f"""
            <div style='background:#fff7ec;border:1px solid #e0a000;border-radius:8px;padding:12px;margin-bottom:12px'>
              <div style='font-weight:bold;color:#7a4a00;margin-bottom:8px'>Opções da substituição</div>
              <label class='lbl'>Tipo de Medição (afeta o cálculo das retenções):</label>
              <select onchange="_recarregar('tipo_medicao', this.value)"
                      style='width:100%;box-sizing:border-box;padding:8px;border:1px solid #c8d0da;border-radius:6px;margin-bottom:8px'>
                <option value=''>— padrão (com dedução) —</option>
                <option value='NORMAL'{_tm_nor}>Normal (com dedução)</option>
                <option value='SEM DEDUCAO'{_tm_sem}>Sem dedução</option>
              </select>
              <label class='lbl'>Valor da nota (o município só aceita SUBSTITUIR por valor
                igual ou maior; valor menor é cancelamento):</label>
              <div style='display:flex;gap:8px'>
                <input id='valOver' type='text' value='{html.escape(_val_disp)}'
                       style='flex:1;padding:8px;border:1px solid #c8d0da;border-radius:6px'>
                <button type='button' onclick="_recarregar('valor', document.getElementById('valOver').value)"
                        style='padding:8px 12px;border:1px solid #b35900;background:#fff;border-radius:6px;cursor:pointer'>Recalcular</button>
              </div>
              <p class='sub' style='margin-top:8px;background:#fff3e0;border:1px solid #e0a060;padding:8px;border-radius:6px'>
                <b>Substituição automática</b> só funciona se a nota substituída foi emitida pelo
                <b>sistema</b> (RPS série 1). Se a nota antiga foi emitida <b>manual no portal</b>
                e der erro <b>E76</b> ou erro de <b>schema (Série/Tipo)</b>, a prefeitura não aceita
                substituí-la por aqui — use o botão <b>"Substituir" do portal</b> e depois rode o
                <b>/recuperar</b> com o número dela como substituída. Mudar o valor recalcula as retenções.</p>
            </div>"""
        _hidden_over = (f"<input type='hidden' name='tipo_medicao' value='{html.escape(tm_over or '')}'>"
                        f"<input type='hidden' name='valor' value='{html.escape(val_over or '')}'>"
                        f"<input type='hidden' name='serie_sub' value='{html.escape(str(serie_sub) or '1')}'>")
        _script_recarregar = (
            "<script>function _recarregar(p,v){"
            "var u=new URL(window.location.href);"
            "if(v){u.searchParams.set(p,v);}else{u.searchParams.delete(p);}"
            "window.location.href=u.toString();}</script>"
        )
    else:
        _controles_sub = _hidden_over = _script_recarregar = ""

    # Quando o serviço está travado em homologação, isso tem de aparecer: senão
    # alguém "emite" uma nota que não existe e vai cobrar o cliente por ela.
    _aviso_ambiente = ("" if _producao_permitida() else
                       "<div class='warn'>Este serviço está travado em "
                       "<b>HOMOLOGAÇÃO</b> (EMISSAO_NF_AMBIENTE). Nenhuma nota emitida "
                       "aqui tem validade fiscal, mesmo sem marcar o ensaio.</div>")

    # formulário de emissão
    if pode:
        form = f"""
        <div class='card'>
          <form method='post' action='{url_for('.emitir')}' onsubmit="this.querySelector('button').disabled=true;this.querySelector('button').textContent='Emitindo...';">
            {_controles_sub}
            <label class='lbl'><b>Discriminação dos serviços</b> (editável — é o corpo da nota):</label>
            <textarea name='discriminacao' rows='8'>{html.escape(discr_atual)}</textarea>
            <label class='lbl' style='margin-top:8px'><b>Conta p/ Pagamento</b>{_conta_hint}</label>
            <select onchange="_aplicarConta(this)"
                    style="width:100%;box-sizing:border-box;padding:8px;border:1px solid #c8d0da;border-radius:6px;margin-bottom:6px">
              <option value="">— manter a conta atual da discriminação —</option>
              {_opts_conta}
            </select>
            {_script_conta}{_script_recarregar}
            <input type='hidden' name='card_id' value='{html.escape(card_id)}'>
            <input type='hidden' name='token' value='{html.escape(token)}'>
            {sub_hidden}{_hidden_over}
            <div style='background:#eef5ff;border:1px solid #9cc0e8;border-radius:8px;padding:12px;margin:12px 0'>
              <label class='lbl' style='margin:0'>
                <input type='checkbox' name='ensaio' onchange="document.getElementById('btn').textContent=this.checked?'🧪 Ensaiar em homologação':'✅ Confirmar e Emitir'">
                <b>Ensaiar primeiro</b> — manda esta mesma nota para o ambiente de
                TESTE da prefeitura.</label>
              <p class='sub' style='margin:8px 0 0'>O ensaio devolve a nota inteira para
              você conferir, mas <b>não vale como documento fiscal</b> e não grava nada na
              planilha, no Omie, no card ou no Drive. Use quando quiser ver o resultado
              antes de emitir de verdade — nota emitida de verdade não se apaga.</p>
            </div>
            <label class='lbl'><input type='checkbox' name='confirmo' onchange="document.getElementById('btn').disabled=!this.checked">
              Confiro os dados e <b>autorizo a emissão</b> desta NFS-e.</label>
            <button id='btn' type='submit' disabled>✅ Confirmar e Emitir</button>
          </form>
          <p class='sub'>Valores, alíquotas e tomador vêm do card. Para mudá-los, ajuste no Pipefy e recarregue a página.</p>
          {_aviso_ambiente}
        </div>"""
    else:
        form = "<div class='card'><div class='warn'>Emissão bloqueada pela validação acima. " \
               "Ajuste o card no Pipefy e recarregue a página.</div></div>"

    # Link do diagnóstico, já com o token dentro. Sem isto, abrir o diagnóstico
    # exige digitar o endereço E saber o token de cor — e sem o token a página
    # responde "acesso não autorizado", que parece defeito e não é.
    rodape = (f"<p class='sub' style='text-align:center'>"
              f"<a href='{url_for('.diag')}?token={html.escape(token)}'>Diagnóstico</a>"
              f" &nbsp;·&nbsp; "
              f"<a href='{url_for('.recuperar')}?token={html.escape(token)}'>Recuperar entrega</a>"
              f" &nbsp;·&nbsp; "
              f"<a href='{url_for('.regerar')}?token={html.escape(token)}'>Regravar PDFs</a>"
              f" &nbsp;·&nbsp; "
              f"<a href='{url_for('.declaracao')}?token={html.escape(token)}'>Conferir declaração</a>"
              f" &nbsp;·&nbsp; "
              f"<a href='{url_for('.manual')}?token={html.escape(token)}"
              f"&card_id={html.escape(card_id)}'>Nota emitida no portal</a>"
              f" &nbsp;·&nbsp; "
              f"<a href='{url_for('.planilha')}?token={html.escape(token)}"
              f"&card_id={html.escape(card_id)}'>Só a linha da planilha</a>"
              f" &nbsp;·&nbsp; "
              f"<a href='{url_for('.cancelada')}?token={html.escape(token)}"
              f"&card_id={html.escape(card_id)}'>Nota cancelada no portal</a>"
              f" &nbsp;·&nbsp; "
              f"<a href='{url_for('.faturamento')}?token={html.escape(token)}'>"
              f"Base de Faturamento</a>"
              f"</p>")
    return _doc("Emissão NFS-e", sub_banner + cab + f"<div class='card'>{metrics}{alertas}</div>"
                + form + f"<div class='card'><b>Espelho</b>{iframe}</div>" + rodape)


def _pagina_resultado(r):
    log = html.escape(r.get("log", "") or "")
    aviso_num = ""
    # O número devolvido é comparado pelo SEQUENCIAL, não pelo texto: no modelo
    # nacional a nota 3283 volta como "2600000003283" (ano + sequencial), e
    # comparar os textos acusava divergência em TODA nota — alarme que, de tanto
    # aparecer, deixa de ser lido. Aconteceu na primeira nota nacional, 08/10/2026.
    if r.get("prox"):
        devolvido = _worker.sequencial_da_nota(r["numero"])
        esperado = _worker.sequencial_da_nota(r["prox"])
        if devolvido != esperado:
            aviso_num = (f"<div class='warn'>Número devolvido ({r['numero']}) ≠ "
                         f"esperado ({r['prox']}). Confira a numeração.</div>")
        elif str(r["numero"]) != str(r["prox"]):
            aviso_num = (f"<div class='ok'>O número oficial desta nota é "
                         f"<b>{html.escape(str(r['numero']))}</b> — é o formato do "
                         f"padrão nacional: ano (26) mais o nosso sequencial "
                         f"({esperado}). É este número que está no documento do "
                         f"cliente e na planilha; a próxima nota sai como "
                         f"{esperado + 1}.</div>")
    # A nota antiga que saiu de cena: o painel com ✅/❌ nos três lugares, o mesmo
    # da tela de recuperação. Antes isto era um bloco solto que não dizia se cada
    # passo deu certo — e foi exatamente o que passou batido em 09/11/2026.
    sub_box = ""
    if r.get("info_sub"):
        sub_box = _painel_substituicao(r["info_sub"])
    elif r.get("sub"):
        sub_box = (f"<div class='warn'>A NF {html.escape(str(r['sub']))} deveria ter sido "
                   f"marcada como Cancelada, e eu não tenho o resultado disso — confira o "
                   f"log abaixo, e o slot no card.</div>")
    chave = str(r.get("chave") or "")
    chave_box = ""
    if chave:
        chave_box = (f"<div class='card'><b>Chave de acesso nacional</b>"
                     f"<div style='font:14px monospace;word-break:break-all;margin-top:6px'>"
                     f"{html.escape(chave)}</div>"
                     f"<p class='sub'>No modelo nacional é a chave que identifica a nota — "
                     f"ela substituiu o antigo código de verificação, e é por ela que o "
                     f"cliente consulta a nota no portal nacional.</p></div>")

    if r.get("so_planilha"):
        # Página própria de propósito: a de emissão diria "nota emitida" e "os
        # documentos sobem no Drive", e aqui nada disso aconteceu — só a linha.
        return _doc("Linha gravada na planilha", f"""
          <h1>Só a linha da planilha</h1>
          <div class='ok'>Nota <b>{html.escape(str(r['numero']))}</b>, emissão
            {html.escape(str(r['data']))}.</div>
          <div class='card'><b>O que foi feito</b><pre>{log}</pre></div>
          <p class='sub'>Nada além da planilha foi tocado: nenhuma nota foi emitida,
          o Omie não mudou, o card não ganhou slot novo e ninguém recebeu aviso.
          Confira a linha na aba "Notas BWS" — as colunas de Q em diante são fórmulas
          e preenchem sozinhas.</p>""")

    if r.get("ensaio"):
        return _doc("Ensaio em homologação", f"""
          <h1>Ensaio em homologação — <u>sem validade fiscal</u></h1>
          <div class='warn'>Esta nota foi emitida no ambiente de TESTE da prefeitura.
            Ela não vale como documento fiscal, e <b>nada</b> foi gravado na planilha, no
            Omie, no card ou no Drive. Serve para você conferir a nota inteira antes de
            emitir de verdade.</div>
          <div class='ok'>Número no ensaio: <b>{html.escape(str(r['numero']))}</b> —
            {html.escape(str(r['data']))}.</div>
          {chave_box}
          <div class='card'><b>O que a prefeitura devolveu</b><pre>{log}</pre></div>
          <p>Conferiu e está certo? Volte ao card, desmarque o ensaio e emita de verdade.</p>""")

    return _doc("NFS-e emitida", f"""
      <h1>NFS-e emitida</h1>
      <div class='ok'>✅ Nota <b>{html.escape(str(r['numero']))}</b> emitida —
        emissão {html.escape(str(r['data']))}.</div>
      {aviso_num}
      {chave_box}
      {sub_box}
      <div class='card'><b>Log do pós-emissão</b><pre>{log}</pre></div>
      <p>Pode fechar esta aba. Os documentos sobem no Drive e os links vão pra Descrição do
      card. A nota nacional já sai junto — não há mais nada para esperar.</p>""")
