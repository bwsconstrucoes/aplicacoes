# -*- coding: utf-8 -*-
"""
QR Pix e código de barras de boleto.

REAPROVEITADO do Streamlit sem mudar uma linha de regra: este arquivo só
depende de `re`, `io` e da biblioteca de código de barras. Não havia por que
reescrever — a montagem do BR Code, o dígito verificador e o desempate entre
CPF e celular custaram tempo para acertar e estão testados no uso diário.

A única mudança é o `import` do módulo vizinho, que dentro de um pacote precisa
ser relativo.
"""
"""
pagamentos.py — interpreta a forma de pagamento (col J) e a info de pagamento
(col Y), e gera as imagens para leitura em tela:

  - Pix (forma Pix/BeeVale): QR a partir da chave (monta payload) ou direto do
    "copia e cola" quando a Y já vem nesse formato.
  - Boleto (forma Boleto): código de barras (Interleaved 2of5) a partir da col AI.

Também concentra a regra do ALERTA LARANJA (cadastro que impede pagar).
"""

import io
import re
from . import pix_brcode

def extrair_chave(y: str):
    """Texto após 'Chave Pix:'. Retorna None se não houver chave de fato.

    ⚠️ A limpeza mora em `pix_brcode.limpar_rotulo`, e é de propósito: esta
    função dizia quem "tem chave" para o alerta laranja, enquanto o QR era
    montado por outro caminho, com o texto cru. As duas leituras divergiram
    e o rótulo foi parar DENTRO do payload. Uma regra, um lugar.
    """
    if not y:
        return None
    return pix_brcode.limpar_rotulo(str(y)) or None


def eh_copia_cola(chave: str) -> bool:
    return pix_brcode.eh_copia_cola(chave)


def classificar(forma: str, y: str) -> dict:
    """{tipo: pix|boleto|outro, subtipo: chave|copia_cola|None, chave, falta_chave}"""
    f = (forma or "").strip().lower()
    pix_like = ("pix" in f) or ("beevale" in f)
    chave = extrair_chave(y)
    if pix_like:
        if not chave:
            return {"tipo": "pix", "subtipo": None, "chave": None, "falta_chave": True}
        sub = "copia_cola" if eh_copia_cola(chave) else "chave"
        return {"tipo": "pix", "subtipo": sub, "chave": chave, "falta_chave": False}
    if "boleto" in f:
        return {"tipo": "boleto", "subtipo": None, "chave": None, "falta_chave": False}
    return {"tipo": "outro", "subtipo": None, "chave": None, "falta_chave": False}


# ---------------------------------------------------------------------------
# PIX
# ---------------------------------------------------------------------------
def _limpar_copia_cola(chave: str) -> str:
    """Prepara o payload 'copia e cola' SEM destruir os espaços internos legítimos
    (nome/cidade contam no tamanho declarado do TLV e no CRC — removê-los quebra
    a leitura do QR). Estratégia:
      1) corta qualquer texto antes do '000201';
      2) remove SÓ quebras de linha/tabs (colagem quebrada em linhas);
      3) valida o CRC: se não fechar, tenta a variante sem espaço algum (payloads
         que ganharam espaços por quebra de célula) e usa a que validar."""
    s = str(chave or "").strip()
    i = s.find("000201")
    if i > 0:
        s = s[i:]
    cand1 = re.sub(r"[\r\n\t]+", "", s).strip()

    def _crc_ok(p: str) -> bool:
        return (len(p) > 8 and "6304" in p[-8:]
                and pix_brcode.crc16(p[:-4]) == p[-4:].upper())

    if _crc_ok(cand1):
        return cand1
    cand2 = re.sub(r"\s+", "", s)
    if _crc_ok(cand2):
        return cand2
    return cand1        # nenhum validou: preserva os espaços (menos destrutivo)


def gerar_pix(chave: str, valor, nome: str, copia_cola: bool = False):
    """Retorna (png_bytes, payload). Levanta exceção se não der pra montar."""
    if copia_cola:
        payload = _limpar_copia_cola(chave)
        # ⚠️ O PAYLOAD PRONTO TAMBÉM PODE ESTAR PODRE POR DENTRO — 20/09/2026.
        #
        # Um "copia e cola" que já vem na planilha pode ter sido gerado pelo
        # próprio sistema ANTES do conserto do rótulo, e devolvido para a
        # coluna depois. Aí ele passa por aqui intacto: o CRC dele fecha
        # (foi calculado sobre o texto errado), então nada denuncia o
        # defeito — e o QR continua saindo quebrado para sempre.
        #
        # Quando a chave de dentro traz rótulo, o payload é remontado limpo,
        # com o valor e o credor da própria SP. Fora esse caso, não se
        # encosta nele: payload pronto é para ser reproduzido como veio.
        dentro = pix_brcode.chave_de_dentro(payload)
        if dentro:
            limpa = pix_brcode.limpar_rotulo(dentro)
            if limpa and limpa != dentro:
                payload = pix_brcode.montar_payload(
                    pix_brcode.normalizar_chave(limpa),
                    pix_brcode.formatar_valor(valor),
                    nome=nome or "RECEBEDOR")
    else:
        limpa = pix_brcode.normalizar_chave(chave)
        # Sem chave, o payload sairia com o campo vazio — um QR que abre,
        # é lido e recusado na hora de pagar. Melhor recusar aqui, onde dá
        # para escrever o motivo na tela.
        if not limpa:
            raise ValueError("Sem chave Pix no cadastro desta SP.")
        payload = pix_brcode.montar_payload(
            limpa,
            pix_brcode.formatar_valor(valor),
            nome=nome or "RECEBEDOR")
    return pix_brcode.qr_png_bytes(payload), payload


# ---------------------------------------------------------------------------
# BOLETO (código de barras)
# ---------------------------------------------------------------------------
def linha_para_barcode(linha47: str):
    """Converte linha digitável de boleto bancário (47 díg.) no código de barras (44)."""
    d = re.sub(r"\D", "", linha47 or "")
    if len(d) != 47:
        return None
    c1, c2, c3 = d[0:9], d[10:20], d[21:31]
    dv, c5 = d[32], d[33:47]
    return d[0:4] + dv + c5 + c1[4:9] + c2 + c3  # 44 dígitos


def codigo_boleto(ai: str):
    """
    Normaliza a coluna AI -> (codigo_digitos, status).
    status: 'ok' | 'invalido' | 'fora_padrao'
    """
    raw = str(ai or "").strip()
    if not raw:
        return None, "fora_padrao"
    if "INVALIDO" in raw.upper():
        return None, "invalido"
    d = re.sub(r"\D", "", raw)
    if len(d) == 47:                      # linha digitável bancária -> barcode 44
        conv = linha_para_barcode(d)
        if conv:
            d = conv
    if len(d) in (44, 48):                # ITF exige nº par de dígitos (44/48 ok)
        return d, "ok"
    return d, "fora_padrao"


# ---------------------------------------------------------------------------
# BOLETO INVÁLIDO — a etiqueta da lista (22/12/2026)
#
# O dono: *"existe alguma regra que identifique que o código de barras de um
# boleto é inválido? Porque eu preciso colocar uma tag, da mesma forma que temos
# a tag Atualizar Pix."*
#
# Havia meia regra: o filtro "Boleto inválido" e a Auditoria só pegam o código
# vazio, zerado ou com a palavra INVALIDO — que é o que o botão Atualiza SP
# escreve quando o código não passa. Código digitado errado SEM essa palavra
# passava. Aqui a conferência é a de verdade: a quantidade de dígitos e os
# DÍGITOS VERIFICADORES, com as mesmas contas do Atualiza SP (módulo 10 e 11),
# importadas de lá e não copiadas.
#
# O universo é o mesmo da etiqueta "Atualizar Pix": forma de pagamento Boleto e
# Status Pgt diferente de Pago e de Cancelado.
# ---------------------------------------------------------------------------
def _barras_conferem(d: str) -> bool:
    from app.apps.atualizaspbotao.boleto import (modulo10, modulo11_arrecadacao,
                                                 modulo11_boleto,
                                                 validar_codigo_barras_generico)
    if len(d) in (47, 48):
        return validar_codigo_barras_generico(d)["valido"]
    if len(d) == 44 and d.startswith("8"):
        # Conta de consumo / tributo lido pela leitora: o DV é o 4º dígito.
        calculo = modulo10 if d[2] in "67" else modulo11_arrecadacao
        return calculo(d[:3] + d[4:]) == int(d[3])
    if len(d) == 44:
        # Boleto bancário lido pela leitora: o DV geral é o 5º dígito.
        return modulo11_boleto(d[:4] + d[5:]) == int(d[4])
    return False


def boleto_invalido(forma, codigo_barras, status_pgt="") -> str:
    """O motivo de o boleto ser inválido, ou "" quando está certo (ou não se aplica)."""
    if "boleto" not in _normal(forma):
        return ""
    situacao = _normal(status_pgt)
    if situacao == "pago" or situacao.startswith("cancel"):
        return ""
    bruto = str(codigo_barras or "")
    if "invalido" in _normal(bruto):
        return "marcado INVALIDO na entrada da SP"
    d = re.sub(r"\D", "", bruto)
    if not d or not d.strip("0"):
        return "sem código de barras"
    if len(d) not in (44, 47, 48):
        return f"{len(d)} dígitos (o certo é 44, 47 ou 48)"
    if len(d) == 48 and not d.startswith("8"):
        return "48 dígitos que não são de conta de consumo ou tributo"
    if not _barras_conferem(d):
        return "o dígito verificador não confere (código digitado ou lido errado)"
    return ""


def barcode_png_bytes(ai: str):
    """Retorna (png_bytes|None, status). Mantido por compatibilidade."""
    d, status = codigo_boleto(ai)
    if status != "ok":
        return None, status
    import barcode
    from barcode.writer import ImageWriter
    itf = barcode.get("itf", d, writer=ImageWriter())
    buf = io.BytesIO()
    # 1 pixel inteiro por módulo (dpi de tela) => barras nítidas quando exibidas
    # no tamanho nativo, sem o navegador "esticar" (que é o que borrava).
    itf.write(buf, options={"module_width": 0.2646, "module_height": 12.0, "dpi": 96,
                            "font_size": 9, "text_distance": 2.0, "quiet_zone": 3.0})
    return buf.getvalue(), "ok"


def barcode_svg(ai: str):
    """Retorna (svg_str|None, status). SVG vetorial: nítido em qualquer largura."""
    d, status = codigo_boleto(ai)
    if status != "ok":
        return None, status
    import barcode
    from barcode.writer import SVGWriter
    itf = barcode.get("itf", d, writer=SVGWriter())
    buf = io.BytesIO()
    itf.write(buf, options={"module_width": 0.3, "module_height": 20.0,
                            "font_size": 9, "text_distance": 3.0, "quiet_zone": 5.0})
    svg = buf.getvalue().decode("utf-8")
    # O SVGWriter emite as barras em milímetros (ex.: x="5mm") e o <svg> com
    # width/height em mm, SEM viewBox. Para a largura responsiva (width:100%) o
    # navegador converte "mm" em px (96/25.4 ≈ 3.78). Logo o viewBox precisa estar
    # NA MESMA escala (px), senão ele mostra só uma fatia e "corta" o código.
    mm2px = 96.0 / 25.4
    m = re.search(r'<svg([^>]*)>', svg)
    if m:
        wm = re.search(r'width="([\d.]+)mm"', m.group(1))
        hm = re.search(r'height="([\d.]+)mm"', m.group(1))
        if wm and hm:
            vbw = float(wm.group(1)) * mm2px
            vbh = float(hm.group(1)) * mm2px
            novo = (f'<svg version="1.1" xmlns="http://www.w3.org/2000/svg" '
                    f'viewBox="0 0 {vbw:.2f} {vbh:.2f}" width="100%" '
                    f'preserveAspectRatio="xMidYMid meet">')
            svg = svg[:m.start()] + novo + svg[m.end():]
    return svg, "ok"


# ---------------------------------------------------------------------------
# ALERTA LARANJA (cadastro que impede o pagamento)
# ---------------------------------------------------------------------------
def precisa_atualizar(forma: str, y: str, centro_custo: str) -> bool:
    info = classificar(forma, y)
    falta_chave = info["tipo"] == "pix" and info["falta_chave"]
    sem_cc = str(centro_custo or "").strip() == ""
    return bool(falta_chave or sem_cc)


# A coluna Y com SÓ o rótulo "Chave Pix:" (sem caixa, com ou sem os dois-pontos).
_SO_O_ROTULO = re.compile(r"^\s*chave\s*pix\s*:?\s*$", re.IGNORECASE)


def chave_a_atualizar(forma, info_pgt, status_pgt="") -> bool:
    """A SP é BeeVale/Pix e a "chave" na coluna Y é o aviso "Atualizar Chave"?

    09/10/2026, o dono: *"as SPs que têm o tipo de pagamento BeeVale e a chave
    Pix com a informação 'atualizar chave Pix' a gente precisa tratar antes de
    colocar em agendar"*. É a chave aleatória que a geração da folha põe no card
    (`folha_cards.CHAVE_PIX_A_ATUALIZAR`) — não é chave de verdade, e pagar com
    ela não paga ninguém. Pix entra junto pelo mesmo motivo.
    """
    import unicodedata
    info = classificar(forma, info_pgt)
    if info["tipo"] != "pix":
        return False
    # 22/12/2026, o dono: *"quero adicionar outra condição, quando a coluna Y
    # tiver somente a informação 'Chave Pix:'"* — o rótulo sem chave nenhuma.
    # Só o rótulo: Y vazia, ou com outro texto sem chave, continua de fora.
    if not info["chave"]:
        # 22/12/2026, o dono, logo depois: *"coluna Y vazia com coluna O
        # diferente de Pago ou de Cancelado."* Paga ou cancelada não pede chave.
        if not str(info_pgt or "").strip():
            situacao = _normal(status_pgt)
            return not (situacao == "pago" or situacao.startswith("cancel"))
        return bool(_SO_O_ROTULO.match(str(info_pgt or "")))
    cru = unicodedata.normalize("NFKD", str(info["chave"]))
    limpo = "".join(c for c in cru if not unicodedata.combining(c)).upper()
    if "ATUALIZAR" in limpo:
        return True
    # 23/12/2026: Pix para a chave da conta do SomaPay também é "Atualizar Pix".
    return bool(pix_para_chave_bloqueada(info_pgt, status_pgt))


# ⚑ CHAVES PIX PARA AS QUAIS NÃO SE PAGA MAIS (23/12/2026). O dono, depois de ver
# uma SP do BeeVale ir ao robô com o copia e cola que carrega o saldo da BWS na
# plataforma: *"bloqueia se o pagamento for pra essa chave Pix. Ela é da conta do
# Soma, mas não pagamos mais assim. Será sempre com Pix copia e cola. Nessa
# condição também adicionar Atualizar Pix."*
#
# ⚠️ SÓ A CHAVE DIGITADA SOZINHA. O copia e cola que carrega essa mesma chave
# dentro ("…0136a7398865-d869-…PAYMENT_FILE_…CashInPlatform…") é o jeito NOVO e
# passa — o dono, logo depois: *"antes transferíamos pro Soma e concluíamos o
# pagamento por lá, mas acho que finalizamos com a copia e cola."* Bloquear o
# copia e cola barraria justamente o caminho de agora. Comparada sem hífen e sem
# maiúscula. SP paga ou cancelada não ganha a etiqueta — é histórico.
CHAVES_PIX_BLOQUEADAS = {
    "a7398865-d869-4437-b7a9-fc6fe904c4d7": "a chave da conta do SomaPay",
}


def pix_para_chave_bloqueada(info_pgt, status_pgt="") -> str:
    """A informação de pagamento leva a uma chave da lista acima? Devolve o
    nome da chave (para dizer o motivo) ou ""."""
    situacao = _normal(status_pgt)
    if situacao == "pago" or situacao.startswith("cancel"):
        return ""
    chave = extrair_chave(info_pgt)
    if not chave or eh_copia_cola(chave):
        return ""                 # o copia e cola é o caminho de agora: passa
    texto = re.sub(r"[\s\-]", "", chave).lower()
    for chave, nome in CHAVES_PIX_BLOQUEADAS.items():
        if chave.replace("-", "").lower() in texto:
            return nome
    return ""


def _normal(texto) -> str:
    import unicodedata
    cru = unicodedata.normalize("NFKD", " ".join(str(texto or "").split()))
    return "".join(c for c in cru if not unicodedata.combining(c)).lower()


# OS TIPOS DE DESPESA QUE NÃO TÊM NOTA FISCAL (09/10/2026). O dono: *"quando a
# categoria de despesa for rescisão, férias, salários e ordenados, não precisa
# destaque de número de nota (…) vai ter outras regras, depois eu vou
# adicionando"*. Comparado pelo COMEÇO, sem acento e sem maiúscula
# ("Rescisão", "Rescisões" e "RESCISAO" são o mesmo). Regra nova entra AQUI.
TIPOS_SEM_NOTA = ("rescis", "ferias", "salarios e ordenados")
# E as formas de pagamento que não têm nota: o BeeVale paga gente, não serviço.
FORMAS_SEM_NOTA = ("beevale",)


def falta_nota(forma, tipo_despesa, nf, status_pgt="") -> bool:
    """A SP deveria ter número de nota fiscal e está sem?

    *"Às vezes a gente esquece de conferir se tem o número da nota (…) bater o
    olho e já saber que aquele pagamento tem alguma coisa errada."* Cancelada
    não precisa de nota."""
    if str(nf or "").strip():
        return False
    if _normal(status_pgt).startswith("cancel"):
        return False
    if any(f in _normal(forma) for f in FORMAS_SEM_NOTA):
        return False
    return not _normal(tipo_despesa).startswith(TIPOS_SEM_NOTA)


def atualizar_sp(centro_custo, status_pgt="") -> bool:
    """A SP chegou incompleta do sistema de compras e precisa ser tratada?

    09/10/2026, o dono: *"o sistema de compra gera a solicitação de pagamento e
    ela vem incompleta, os dados vêm na descrição (…) ela vai estar sem centro
    de custo e a conta em erro (…) o fato de estar sem obra já é a trava (…)
    coloca 'atualizar SP'"*. O sinal é a OBRA (centro de custo) em branco.
    Paga ou cancelada não tem mais o que tratar."""
    if str(centro_custo or "").strip():
        return False
    return not _normal(status_pgt).startswith(("pago", "cancel"))


def sem_validacao(validacao, status_pgt="") -> bool:
    """A Validação está em branco numa SP que ainda vai ser paga? (09/10/2026:
    *"quando tem uma SP sem validação fica só a célula em branco; era bom um
    destaque"*). Paga ou cancelada não pede mais validação — destacar o
    histórico inteiro esconderia as que importam."""
    if str(validacao or "").strip():
        return False
    return not _normal(status_pgt).startswith(("pago", "cancel"))


def precisa_validar(validacao, status_pgt="") -> bool:
    """A SP ainda vai ser paga e a Validação NÃO é "Sim"? É a etiqueta "Validar"
    da lista e a trava do Agendar (17/10/2026). O dono: *"a gente não pode
    agendar (…) alguma coisa que não esteja validado (…) colocar a tag também
    de validar, para a gente identificar de cara que aquela SP não está
    validada"*. Diferente de `sem_validacao`, que só olha a célula em branco:
    aqui "Não" (ou qualquer outra coisa) também pede validação."""
    if _normal(validacao).startswith("sim"):
        return False
    return not _normal(status_pgt).startswith(("pago", "cancel"))


def pendencias(forma, info_pgt, centro_custo, codigo_integracao, status_pgt) -> list:
    """
    Lista de pendências de cadastro de um lançamento (para o alerta laranja e
    o destaque no detalhe). Ordem fixa para exibição consistente.
      - 'Centro de Custo'  : coluna H em branco
      - 'Chave Pix'        : Pix/BeeVale com a coluna Y sem a chave
      - 'Integração Omie'  : coluna P sem código E título ainda ativo
                             (não Cancelado e não Pago)
    """
    out = []
    if str(centro_custo or "").strip() == "":
        out.append("Centro de Custo")
    info = classificar(forma, info_pgt)
    if info["tipo"] == "pix" and info["falta_chave"]:
        out.append("Chave Pix")
    status = str(status_pgt or "").strip().lower()
    ativo = status not in ("cancelado", "pago")
    if ativo and str(codigo_integracao or "").strip() == "":
        out.append("Integração Omie")
    return out
