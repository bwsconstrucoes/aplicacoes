# ============================================================================
# ERP — core/importadores/pipefy_cards.py
# Importa CARDS do pipe "SOLICITAÇÕES FINANCEIRO" (301426645) e cria títulos
# no ERP. É a ponte de migração: o financeiro continua no Pipefy enquanto as
# obras escolhidas passam a existir aqui, com os mesmos dados.
#
# Uso: informar IDs de cards (colados da tela do Pipefy) ou varrer o pipe por
# fase. Reusa PIPEFY_API_TOKEN, que já existe no serviço.
#
# Idempotente: card já importado é reconhecido por titulos.ref_pipefy e
# devolvido como "já existente", nunca duplicado.
#
# O que NÃO é importado por decisão de projeto (ver DE_PARA_PIPEFY.md):
#   - dados bancários digitados no card (chave Pix, banco/agência/conta):
#     conta de pagamento vive no cadastro do fornecedor, homologada;
#     o importador apenas REPORTA a chave encontrada para conferência.
# ============================================================================
from __future__ import annotations

import json
import os
import re
import logging
import time
import urllib.request

import requests
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Optional

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.apps.erp.core.cadastros import fornecedores as svc_forn
from app.apps.erp.core.cadastros.validadores import cnpj_valido, cpf_valido, somente_digitos
from app.apps.erp.core.comum.auditoria import ErroValidacao
from app.apps.erp.core.titulos import service as svc_tit
from app.apps.erp.db.models.cadastros import (
    Categoria, Fornecedor, Obra, StatusConta, TipoTitulo, Usuario,
)
from app.apps.erp.db.models.financeiro import Titulo

logger = logging.getLogger(__name__)

_URL = "https://api.pipefy.com/graphql"
PIPE_FINANCEIRO = "301426645"
_MAX_PARCELAS = 10


class ErroPipefy(Exception):
    """Falha de comunicação, token ausente ou card inexistente."""


# ---------------------------------------------------------------------------
# GraphQL
# ---------------------------------------------------------------------------
def _token() -> str:
    tk = os.environ.get("PIPEFY_API_TOKEN") or os.environ.get("PIPEFY_TOKEN") or ""
    if not tk.strip():
        raise ErroPipefy("PIPEFY_API_TOKEN não configurado no serviço.")
    return tk.strip()


def _gql(query: str, variaveis: dict[str, Any] | None = None) -> dict[str, Any]:
    corpo = json.dumps({"query": query, "variables": variaveis or {}}).encode("utf-8")
    ultimo: Optional[Exception] = None
    for tentativa in range(1, 4):
        try:
            req = urllib.request.Request(_URL, data=corpo, headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {_token()}"})
            with urllib.request.urlopen(req, timeout=60) as resp:
                if resp.status != 200:
                    raise ErroPipefy(f"Pipefy respondeu HTTP {resp.status}.")
                dados = json.loads(resp.read().decode("utf-8"))
            if dados.get("errors"):
                raise ErroPipefy("; ".join(e.get("message", "?") for e in dados["errors"]))
            return dados["data"]
        except ErroPipefy:
            raise
        except Exception as e:
            ultimo = e
            if tentativa < 3:
                time.sleep(2 ** tentativa)
    raise ErroPipefy(f"Falha de rede com o Pipefy: {ultimo}")


Q_CARD = """
query ($id: ID!) {
  card(id: $id) {
    id title createdAt
    current_phase { name }
    fields { field { id label type } name value report_value }
  }
}
"""

Q_FASE = """
query ($id: ID!, $after: String) {
  phase(id: $id) {
    name
    cards(first: 30, after: $after) {
      pageInfo { hasNextPage endCursor }
      edges { node { id title createdAt current_phase { name }
        fields { field { id label type } name value report_value } } }
    }
  }
}
"""


# ---------------------------------------------------------------------------
# Conversores
# ---------------------------------------------------------------------------
# Campos de anexo do pipe financeiro → categoria do anexo no ERP
CAMPOS_ANEXO = {
    "anexos": "OUTRO",
    "anexar_arquivos": "OUTRO",
    "danfe": "NOTA",
    "arquivo_xml": "NOTA",
    "anexo_presta_o_de_conta": "PRESTACAO_CONTAS",
    "comprovante": "COMPROVANTE",
    "comprovante_1_pagamento": "COMPROVANTE",
    "comprovante_2_pagamento": "COMPROVANTE",
    "comprovante_3_pagamento": "COMPROVANTE",
    "comprovante_4_pagamento": "COMPROVANTE",
    "comprovante_5_pagamento": "COMPROVANTE",
    "comprovante_6_pagamento": "COMPROVANTE",
}
# 22/12/2026: 20 → 25 MB, o mesmo teto de quem guarda (`armazenamento.salvar`),
# que comprime o PDF depois. Entre 20 e 25 MB o arquivo era recusado à toa.
MAX_ANEXO_BYTES = 25 * 1024 * 1024
# ⚑ 22/12/2026 — ARQUIVO GRANDE É REDUZIDO, NÃO RECUSADO. O dono: "esses 25 MB
# com certeza é uma foto numa resolução absurdamente alta sem necessidade
# nenhuma." Acima do teto normal, o arquivo vai para o DISCO (não para a
# memória do serviço, que é dividida com o ponto, a mensageria e o resto) e é
# reduzido página por página. Só o resultado, já pequeno, segue o caminho de
# sempre. Este é o teto do que se aceita baixar para reduzir.
TETO_PARA_REDUZIR = 200 * 1024 * 1024
DPI_GRANDE = 150          # escaneado legível na tela e na impressão
QUALIDADE_GRANDE = 75
LADO_MAX_GRANDE = 2400    # px no maior lado de foto


def extrair_urls_anexo(valor: Any) -> list[str]:
    """O campo de anexo do Pipefy traz uma lista de URLs (JSON ou texto)."""
    if valor in (None, "", "[]"):
        return []
    if isinstance(valor, list):
        itens = valor
    else:
        texto = str(valor).strip()
        try:
            itens = json.loads(texto)
            if not isinstance(itens, list):
                itens = [itens]
        except json.JSONDecodeError:
            itens = [t for t in re.split(r"[\s,]+", texto) if t]
    urls = []
    for i in itens:
        u = i.get("url") if isinstance(i, dict) else str(i)
        if u and u.startswith("http"):
            urls.append(u)
    return urls


def campos_de_anexo_desconhecidos(card: dict[str, Any]) -> list[dict[str, str]]:
    """Campos de ANEXO do card que este importador não conhece.

    `CAMPOS_ANEXO` é uma lista fixa de identificadores do pipe financeiro. Se
    o pipe ganhar um campo de anexo novo — ou se um pipe diferente for
    importado —, os arquivos daquele campo simplesmente não viriam, e o
    relatório diria "0 anexos" sem que nada parecesse errado.

    Silêncio é o pior resultado possível numa migração: a SP entra, parece
    completa, e a nota fiscal dela ficou para trás sem ninguém notar. Aqui o
    campo desconhecido é NOMEADO no relatório, para alguém decidir.
    """
    achados = []
    for f in card.get("fields") or []:
        campo = f.get("field") or {}
        fid = campo.get("id") or ""
        tipo = (campo.get("type") or "").lower()
        if tipo != "attachment" or fid in CAMPOS_ANEXO:
            continue
        if not extrair_urls_anexo(f.get("value") or f.get("report_value")):
            continue        # campo de anexo vazio não é problema de ninguém
        achados.append({"campo": fid, "rotulo": campo.get("label") or fid,
                        "quantos": len(extrair_urls_anexo(
                            f.get("value") or f.get("report_value")))})
    return achados


def _categoria_pelo_rotulo(rotulo: str) -> str:
    """A categoria do anexo pelo NOME do campo, quando o identificador não está
    em `CAMPOS_ANEXO`. Comprovante antes de nota: "comprovante da nota" é
    comprovante."""
    import unicodedata
    r = "".join(c for c in unicodedata.normalize("NFKD", str(rotulo or ""))
                if not unicodedata.combining(c)).lower()
    if "comprovante" in r:
        return "COMPROVANTE"
    if "prestac" in r:
        return "PRESTACAO_CONTAS"
    if "boleto" in r:
        return "BOLETO"
    if any(p in r for p in ("danfe", "nota", "xml", "nf-e", "nfs")):
        return "NOTA"
    if "guia" in r:
        return "GUIA"
    if "contrato" in r:
        return "CONTRATO"
    return "OUTRO"


def anexos_do_card(card: dict[str, Any]) -> list[tuple[str, str, str]]:
    """[(campo, categoria, url)] de TODOS os campos de anexo do card.

    ⚑ 18/12/2026 — o dono: *"a sincronização não está trazendo os anexos do
    Pipefy"*. A lista fixa `CAMPOS_ANEXO` foi escrita sem o pipe na frente
    ("anexos", "danfe", "comprovante"…); campo com outro identificador era
    ignorado EM SILÊNCIO. Aqui vale o TIPO do campo (attachment): o que está
    na lista usa a categoria dela; o resto, a categoria pelo rótulo."""
    saida: list[tuple[str, str, str]] = []
    vistos: set[str] = set()
    for f in card.get("fields") or []:
        campo = f.get("field") or {}
        fid = campo.get("id") or ""
        tipo = (campo.get("type") or "").lower()
        if tipo != "attachment" and fid not in CAMPOS_ANEXO:
            continue
        categoria = CAMPOS_ANEXO.get(fid) or _categoria_pelo_rotulo(campo.get("label") or fid)
        for url in extrair_urls_anexo(f.get("value") or f.get("report_value")):
            if url not in vistos:
                vistos.add(url)
                saida.append((fid, categoria, url))
    return saida


_DRIVE_ID = re.compile(r"drive\.google\.com/(?:file/d/([\w-]+)|open\?id=([\w-]+)|"
                       r"uc\?[^ ]*?id=([\w-]+))")


def baixar_url(url: str) -> bytes:
    """O conteúdo de um link de anexo, com teto de tamanho. Levanta exceção com
    o motivo em português.

    Serve aos três lugares onde os anexos das SPs moram hoje: o depósito do
    Pipefy (link assinado), o Dropbox (onde o Make copia o anexo e a baixa
    grava o comprovante) e o Google Drive (pela conta de serviço, que lê também
    o arquivo restrito — é o mesmo caminho do Análise de SPs)."""
    url = str(url or "").strip()
    achado = _DRIVE_ID.search(url)
    if achado:
        from app.apps.analisesps import drive
        conteudo = drive.baixar_arquivo(next(g for g in achado.groups() if g))
        if len(conteudo) > MAX_ANEXO_BYTES:
            raise ValueError(f"arquivo acima de {MAX_ANEXO_BYTES // (1024*1024)} MB")
        return conteudo
    if "dropbox.com" in url:
        url = re.sub(r"([?&])dl=0", r"\1dl=1", url)
        if "dl=1" not in url and "raw=1" not in url:
            url += ("&" if "?" in url else "?") + "dl=1"
    resp = requests.get(url, timeout=60, stream=True)
    resp.raise_for_status()
    # bytearray, não bytes: somar bytes copia o arquivo inteiro a cada pedaço
    # de 64 KB — num PDF de 20 MB eram ~3 GB de cópia só para juntar os pedaços.
    buf = bytearray()
    pedacos = resp.iter_content(64 * 1024)
    for pedaco in pedacos:
        buf += pedaco
        if len(buf) > MAX_ANEXO_BYTES:
            # grande: o resto vai direto para o disco e o arquivo é reduzido
            return _reduzir_grande(buf, pedacos)
    conteudo = bytes(buf)
    del buf
    # Link vencido ou privado do Dropbox/Drive devolve a PÁGINA de login, não o
    # arquivo. Guardar essa página como "nota fiscal" seria o pior desfecho.
    if conteudo[:512].lstrip()[:1] == b"<" and ("dropbox" in url or "google" in url):
        raise ValueError("o link devolveu uma página, não o arquivo (link privado ou vencido)")
    return conteudo


def _reduzir_grande(inicio: bytearray, resto) -> bytes:
    """Termina de baixar em arquivo temporário (até `TETO_PARA_REDUZIR`) e
    devolve o arquivo reduzido — PDF rasterizado página a página, foto com o
    lado maior em `LADO_MAX_GRANDE`. A memória usada é a de UMA página por vez,
    não a do arquivo inteiro. Se nem reduzido couber no teto normal, recusa
    dizendo os dois tamanhos."""
    import gc
    import tempfile
    mb = lambda n: f"{n / (1024 * 1024):.0f} MB"  # noqa: E731
    tipo = ("pdf" if bytes(inicio[:5]) == b"%PDF-" else
            "imagem" if bytes(inicio[:3]) == b"\xff\xd8\xff" or bytes(inicio[:8]) == b"\x89PNG\r\n\x1a\n"
            else None)
    if tipo is None:
        raise ValueError(f"arquivo acima de {mb(MAX_ANEXO_BYTES)} e não é PDF nem foto — não dá para reduzir")
    with tempfile.NamedTemporaryFile(suffix=".pdf" if tipo == "pdf" else ".img") as tmp:
        tmp.write(inicio)
        tamanho = len(inicio)
        inicio.clear()
        for pedaco in resto:
            tmp.write(pedaco)
            tamanho += len(pedaco)
            if tamanho > TETO_PARA_REDUZIR:
                raise ValueError(f"arquivo acima de {mb(TETO_PARA_REDUZIR)} — grande demais até para reduzir")
        tmp.flush()
        try:
            final = reduzir_pdf(tmp.name) if tipo == "pdf" else reduzir_foto(tmp.name)
        finally:
            gc.collect()
    if len(final) > MAX_ANEXO_BYTES:
        raise ValueError(f"arquivo de {mb(tamanho)}, e mesmo reduzido ficou com {mb(len(final))} "
                         f"(o teto é {mb(MAX_ANEXO_BYTES)})")
    logger.info("Anexo grande reduzido: %s → %s", mb(tamanho), mb(len(final)))
    return final


def reduzir_pdf(caminho: str) -> bytes:
    """Cada página vira uma imagem de `DPI_GRANDE` — o escaneado de 600 dpi
    (ou a foto de celular colada no PDF) cai para o que se lê de fato. O PDF
    de entrada é lido do disco; uma página na memória de cada vez."""
    import fitz
    escala = DPI_GRANDE / 72.0
    origem, novo = fitz.open(caminho), fitz.open()
    try:
        for pagina in origem:
            pix = pagina.get_pixmap(matrix=fitz.Matrix(escala, escala))
            jpeg = pix.tobytes("jpeg", jpg_quality=QUALIDADE_GRANDE)
            pix = None
            p = novo.new_page(width=pagina.rect.width, height=pagina.rect.height)
            p.insert_image(p.rect, stream=jpeg)
            # a biblioteca guarda as imagens já lidas num depósito interno;
            # sem esvaziar a cada página, o "uma página por vez" não vale
            fitz.TOOLS.store_shrink(100)
        return novo.tobytes(garbage=4, deflate=True)
    finally:
        novo.close()
        origem.close()


def reduzir_foto(caminho: str) -> bytes:
    """Foto com o lado maior em `LADO_MAX_GRANDE`. O `draft` faz o JPEG ser
    decodificado já pequeno — sem ele, uma foto de 50 megapixels ocupa 150 MB
    na memória antes de encolher."""
    import io as _io
    from PIL import Image
    with Image.open(caminho) as img:
        img.draft("RGB", (LADO_MAX_GRANDE, LADO_MAX_GRANDE))
        img = img.convert("RGB")
        img.thumbnail((LADO_MAX_GRANDE, LADO_MAX_GRANDE))
        buf = _io.BytesIO()
        img.save(buf, format="JPEG", quality=QUALIDADE_GRANDE, optimize=True)
        return buf.getvalue()


def _nome_pela_url(url: str, padrao: str) -> str:
    from urllib.parse import unquote, urlparse
    return unquote(os.path.basename(urlparse(url).path)) or padrao


def guardar_anexos(s, itens: list[tuple[str, str, str]], titulo_id: int, usuario,
                   origem: str = "Pipefy") -> list[dict[str, Any]]:
    """Baixa cada (campo, categoria, url) e guarda preso ao título. Falha de um
    arquivo não interrompe os outros: fica relatada. O mesmo arquivo vindo de
    dois lugares vira UM anexo (o armazenamento guarda por hash)."""
    from app.apps.erp.core.documentos.armazenamento import salvar

    trazidos = []
    for campo, categoria, url in itens:
        nome = _nome_pela_url(url, f"{campo}.bin")
        try:
            conteudo = baixar_url(url)
            anexo = salvar(s, conteudo, nome, entidade_tipo="titulo",
                           entidade_id=titulo_id, categoria=categoria,
                           descricao=f"Importado do {origem} ({campo})", usuario=usuario)
            trazidos.append({"campo": campo, "arquivo": anexo.nome_arquivo, "id": anexo.id,
                             "categoria": anexo.categoria_anexo,
                             "kb": round((anexo.tamanho_bytes or 0) / 1024, 1)})
        except Exception as e:
            logger.warning("%s: anexo %s não veio (%s)", origem, nome, e)
            trazidos.append({"campo": campo, "arquivo": nome, "erro": str(e)[:120]})
    return trazidos


def baixar_anexos_do_card(s, card_campos: dict[str, Any], titulo_id: int,
                          usuario) -> list[dict[str, Any]]:
    """Traz os arquivos do card para o banco do ERP.

    Sem isso, a SP importada chega sem a nota e sem o comprovante — que é
    justamente o que se precisa consultar depois. Falha de download não
    interrompe a importação: fica relatada.
    """
    itens = [(campo, categoria, url) for campo, categoria in CAMPOS_ANEXO.items()
             for url in extrair_urls_anexo(card_campos.get(campo))]
    return guardar_anexos(s, itens, titulo_id, usuario)


def _conta_do_card(s, fornecedor, dados: dict[str, Any], usuario):
    """Cria a conta do credor com o que está no card, já homologada.

    Vale só na IMPORTAÇÃO: a SP foi lançada, conferida e muitas vezes paga no
    Pipefy — o dado bancário já passou pelo crivo humano lá. Refazer a
    homologação seria retrabalho puro. A conta nasce marcada com a origem, de
    modo que dá para auditar depois o que veio da migração e o que foi
    homologado aqui dentro.
    """
    from app.apps.erp.core.cadastros.validadores import somente_digitos
    from app.apps.erp.core.comum.auditoria import registrar_evento
    from app.apps.erp.db.models.cadastros import FormaPagamento, FornecedorConta, StatusConta

    forma = dados.get("forma_pagamento")
    chave = (dados.get("chave_pix_no_card") or "").strip()
    campos = dados.get("campos_crus") or {}

    if forma == "PIX":
        if not chave:
            return None
        digitos = somente_digitos(chave)
        if "@" in chave:
            tipo_chave = "EMAIL"
        elif len(digitos) == 11 and chave.strip().isdigit():
            tipo_chave = "CPF"
        elif len(digitos) == 14:
            tipo_chave = "CNPJ"
        elif 10 <= len(digitos) <= 13:
            tipo_chave = "TELEFONE"
        else:
            tipo_chave = "ALEATORIA"
        conta = FornecedorConta(
            fornecedor_id=fornecedor.id, forma=FormaPagamento.PIX,
            pix_tipo=tipo_chave, pix_chave=chave,
            titular_nome=fornecedor.razao_social, titular_doc=fornecedor.cnpj_cpf,
            status=StatusConta.HOMOLOGADA,
            homologada_por=(usuario.id if usuario else None),
            homologada_em=datetime.now())
    else:   # TED: banco/agência/conta digitados no card
        banco = _texto(campos.get("banco") or campos.get("banco_1"))
        agencia = _texto(campos.get("ag_ncia") or campos.get("agencia"))
        numero = _texto(campos.get("conta") or campos.get("conta_corrente"))
        if not (banco and agencia and numero):
            return None
        conta = FornecedorConta(
            fornecedor_id=fornecedor.id, forma=FormaPagamento.TED,
            banco_codigo=somente_digitos(banco)[:3] or banco[:3],
            agencia=agencia, conta=numero,
            titular_nome=fornecedor.razao_social, titular_doc=fornecedor.cnpj_cpf,
            status=StatusConta.HOMOLOGADA,
            homologada_por=(usuario.id if usuario else None),
            homologada_em=datetime.now())
    s.add(conta)
    s.flush()
    registrar_evento(s, "fornecedor", fornecedor.id, "CONTA_IMPORTADA_DO_PIPEFY", {
        "forma": forma, "chave": conta.pix_chave or
        f"{conta.banco_codigo}/{conta.agencia}/{conta.conta}",
        "observacao": "homologada na migração; lançamentos novos seguem exigindo "
                      "homologação manual"}, usuario.id if usuario else None)
    return conta


def normalizar_codigo_barras(valor: Any) -> Optional[str]:
    """Extrai a linha digitável do campo do Pipefy.

    O campo não vem limpo: costuma trazer o VALOR colado no fim, separado por
    hífen ("0019...0000100000-1000,00"), e, quando o boleto não existe ou não
    passou na validação, vem a palavra INVALIDO ou só zeros. Nesses casos o
    título tem que ser importado SEM código de barras, e não com lixo dentro.
    """
    texto = _texto(valor).strip()
    if not texto:
        return None
    if "INVALID" in texto.upper() or "ERRO" in texto.upper():
        return None
    # o valor vem depois do último hífen: 0019...-1000,00
    if "-" in texto:
        texto = texto.rsplit("-", 1)[0]
    digitos = re.sub(r"\D", "", texto)
    if not digitos or set(digitos) == {"0"}:
        return None
    if len(digitos) not in (47, 48):
        logger.info("Pipefy: código de barras com %d dígitos ignorado (esperado 47 ou 48)",
                    len(digitos))
        return None
    return digitos


def _mapa_campos(card: dict[str, Any]) -> dict[str, str]:
    """{id_do_campo: valor legível}.

    Campos CONNECTOR do Pipefy devolvem em `value` o ID do card conectado
    (ex.: ["1329563540"]), não o nome. O nome vem em `report_value`. Sem esta
    distinção, "Tipo de Despesa" e "Centro de Custo" chegavam como número e
    nunca casavam com a categoria nem com a obra.
    """
    mapa: dict[str, str] = {}
    for f in card.get("fields") or []:
        campo = f.get("field") or {}
        fid = campo.get("id") or ""
        if not fid:
            continue
        tipo = (campo.get("type") or "").lower()
        val = f.get("value")
        rep = f.get("report_value")
        if tipo in ("connector", "connector_field", "database_connection"):
            # prefere o rótulo; só usa o ID se não houver rótulo
            escolhido = rep if rep not in (None, "", "[]") else val
        else:
            escolhido = val if val not in (None, "", "[]") else rep
        if escolhido not in (None, "", "[]"):
            mapa[fid] = escolhido
    return mapa


def _texto(valor: Optional[str]) -> str:
    """Campos connector/checklist vêm como JSON '["Sede"]'."""
    if not valor:
        return ""
    v = str(valor).strip()
    if v.startswith("["):
        try:
            lista = json.loads(v)
            return str(lista[0]).strip() if lista else ""
        except (json.JSONDecodeError, IndexError):
            return v.strip("[]\" ")
    return v


def _lista(valor: Optional[str]) -> list[str]:
    if not valor:
        return []
    v = str(valor).strip()
    if v.startswith("["):
        try:
            return [str(x).strip() for x in json.loads(v) if str(x).strip()]
        except json.JSONDecodeError:
            return []
    return [v]


def _valor(txt: Optional[str]) -> Optional[Decimal]:
    if txt in (None, ""):
        return None
    v = str(txt).strip().replace("R$", "").strip()
    if "," in v:                       # 1.234,56 → 1234.56
        v = v.replace(".", "").replace(",", ".")
    try:
        return Decimal(v).quantize(Decimal("0.01"))
    except InvalidOperation:
        return None


def _data(txt: Optional[str]):
    if not txt:
        return None
    v = str(txt).strip()
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%Y-%m-%dT%H:%M:%S%z", "%d/%m/%Y %H:%M"):
        try:
            return datetime.strptime(v[:len(fmt) + 6] if "%z" in fmt else v[:10], fmt).date()
        except ValueError:
            continue
    return None


# ---------------------------------------------------------------------------
# Tradução card → payload de título
# ---------------------------------------------------------------------------
def extrair_dados(card: dict[str, Any]) -> dict[str, Any]:
    """Traduz um card do pipe financeiro para o formato de criar_titulo,
    mais os campos auxiliares que o importador usa para casar cadastros."""
    c = _mapa_campos(card)
    procedimento = _texto(c.get("selecione_o_procedimento"))

    # credor: nome + documento
    nome_credor = _texto(c.get("local")) or _texto(c.get("fornecedor"))
    cnpj = somente_digitos(_texto(c.get("cnpj")))
    cpf = somente_digitos(_texto(c.get("cpf")))
    documento = cnpj if cnpj_valido(cnpj) else (cpf if cpf_valido(cpf) else "")
    tipo_pessoa = "PJ" if documento and len(documento) == 14 else "PF"

    # parcelas: 1..10 ou parcela única
    parcelas: list[dict[str, Any]] = []
    for i in range(1, _MAX_PARCELAS + 1):
        venc = _data(c.get(f"data_de_vencimento_{i}"))
        val = _valor(c.get("valor_parcela_1" if i == 1 else
                           ("valor_da_parcela_2" if i == 2 else f"valor_parcela_{i}")))
        if venc and val:
            parcelas.append({"vencimento": venc, "valor": str(val),
                             "linha_digitavel": normalizar_codigo_barras(
                                 c.get(f"c_digo_de_barras_{i}"))})
    if not parcelas:
        venc = _data(c.get("data_de_pagamento"))
        val = _valor(c.get("valor"))
        if venc and val:
            parcelas.append({"vencimento": venc, "valor": str(val),
                             "linha_digitavel": normalizar_codigo_barras(
                                 c.get("c_digo_de_barras_11"))})

    # rateio: centros de custo 1..5
    rateios: list[dict[str, Any]] = []
    pares = [("centro_de_custo_1", "valor_centro_de_custo_1"),
             ("centro_de_custo_2", "valor_centro_de_custo_2"),
             ("centro_de_custo_3", "valor_centro_de_custo_3"),
             ("centro_de_custo_4_1", "valor_centro_de_custo_4"),
             ("centro_de_custo_5_1", "valor_centro_de_custo_5")]
    for campo_cc, campo_val in pares:
        cc = _texto(c.get(campo_cc))
        if not cc:
            continue
        rateios.append({"centro_custo": cc, "valor": _valor(c.get(campo_val))})

    total = _valor(c.get("valor"))
    forma_pipefy = _texto(c.get("tipo_de_pagamento")).upper()
    if "BOLETO" in forma_pipefy:
        forma = "BOLETO"
    elif "PIX" in forma_pipefy:
        forma = "PIX"
    elif "TRANSFER" in forma_pipefy or "TED" in forma_pipefy:
        forma = "TED"
    else:
        forma = "PIX"

    descricao = (_texto(c.get("descri_o")) or _texto(c.get("descri_o_da_solicita_o"))
                 or card.get("title") or "").strip()

    chave_pix = next((_texto(c.get(k)) for k in
                      ("cnpj_1", "chave_pix_cpf", "chave_pix_de_email",
                       "chave_pix_telefone", "chave_pix_aleat_ria") if c.get(k)), "")

    tipo_despesa = _texto(c.get("tipo_de_despesa"))
    cc_parece_id = tipo_despesa.isdigit() if tipo_despesa else False

    return {
        "card_id": str(card.get("id")),
        "campos_crus": c,
        "tipo_despesa_e_id": cc_parece_id,
        "titulo_card": card.get("title") or "",
        "fase": ((card.get("current_phase") or {}).get("name")) or "",
        "procedimento": procedimento,
        "numero_sp_origem": _texto(c.get("n_da_solicita_o")),
        "credor_nome": nome_credor,
        "credor_documento": documento,
        "credor_tipo": tipo_pessoa,
        "descricao": descricao,
        "valor_total": str(total) if total else None,
        "forma_pagamento": forma,
        "tipo_despesa": tipo_despesa,
        "data_solicitacao": _data(c.get("data")),
        "nota_fiscal": _texto(c.get("n_da_nota_fiscal")),
        "tem_contrato": bool(_texto(c.get("contrato_de_loca_o"))),
        "tem_pedido": bool(_texto(c.get("pedido_de_compra"))),
        "parcelas": parcelas,
        "rateios": rateios,
        "chave_pix_no_card": chave_pix,
        "anexos_link": _texto(c.get("anexos_link")),
    }


# ---------------------------------------------------------------------------
# Busca
# ---------------------------------------------------------------------------
# Quantos cards vão numa chamada só. O Pipefy aceita várias consultas `card`
# numa requisição (com apelidos); 25 fica folgado no limite de complexidade
# dele, e a resposta não passa de algumas centenas de KB.
CARDS_POR_CHAMADA = 25

_CAMPOS_CARD = "id title createdAt current_phase { name } " \
               "fields { field { id label type } name value report_value }"


def buscar_cards(ids: list[str]) -> list[dict[str, Any]]:
    """Os cards pedidos, em LOTES de 25 por chamada ao Pipefy — não um por um.

    Dono, 13/12/2026: *"como é que vai ser as chamadas de API do Pipefy? O
    ideal é que não seja uma por uma."* Antes eram 40 cards = 40 chamadas (e
    10 s só de espera entre elas); agora 40 cards = 2 chamadas.

    Se o lote falhar (um card apagado faz o Pipefy recusar a consulta inteira),
    aquele lote é refeito card a card, para os outros não se perderem."""
    limpos = list(dict.fromkeys(somente_digitos(str(c)) for c in ids if somente_digitos(str(c))))
    cards: list[dict[str, Any]] = []
    for i in range(0, len(limpos), CARDS_POR_CHAMADA):
        lote = limpos[i:i + CARDS_POR_CHAMADA]
        if i:
            time.sleep(0.25)
        consulta = "query { " + " ".join(
            f'c{j}: card(id: "{cid}") {{ {_CAMPOS_CARD} }}' for j, cid in enumerate(lote)) + " }"
        try:
            d = _gql(consulta)
            cards.extend(d[f"c{j}"] for j in range(len(lote)) if d.get(f"c{j}"))
        except ErroPipefy as e:
            logger.warning("Pipefy: lote de %d cards recusado (%s); refazendo um a um", len(lote), e)
            for cid in lote:
                try:
                    card = _gql(Q_CARD, {"id": cid}).get("card")
                except ErroPipefy as e1:
                    logger.warning("Pipefy: card %s não veio (%s)", cid, e1)
                    continue
                if card:
                    cards.append(card)
                time.sleep(0.25)
    return cards


def buscar_por_fase(phase_id: str, maximo: int = 200) -> list[dict[str, Any]]:
    cards, cursor = [], None
    while len(cards) < maximo:
        d = _gql(Q_FASE, {"id": str(phase_id), "after": cursor})
        fase = d.get("phase") or {}
        bloco = fase.get("cards") or {}
        cards.extend(e["node"] for e in bloco.get("edges", []))
        if not (bloco.get("pageInfo") or {}).get("hasNextPage"):
            break
        cursor = bloco["pageInfo"]["endCursor"]
        time.sleep(0.3)
    return cards[:maximo]


def extrair_ids(texto: str) -> list[str]:
    """Aceita IDs colados de qualquer jeito: um por linha, separados por
    vírgula/espaço, ou URLs (https://app.pipefy.com/open-cards/123456789)."""
    return list(dict.fromkeys(re.findall(r"\b\d{6,}\b", texto or "")))


# ---------------------------------------------------------------------------
# Importação
# ---------------------------------------------------------------------------
def _achar_obra(s: Session, nome_cc: str) -> Optional[Obra]:
    """Casa o centro de custo do Pipefy com a obra do ERP (código ou nome)."""
    if not nome_cc:
        return None
    alvo = nome_cc.strip()
    obra = s.scalars(select(Obra).where(Obra.codigo == alvo.upper())).first()
    if obra:
        return obra
    obra = s.scalars(select(Obra).where(Obra.nome.ilike(alvo))).first()
    if obra:
        return obra
    return s.scalars(select(Obra).where(Obra.nome.ilike(f"%{alvo}%"))).first()


def _achar_categoria(s: Session, tipo_despesa: str) -> tuple[Optional[Categoria], str]:
    """Traduz o tipo de despesa do Pipefy (plano antigo) para a conta nova,
    via de-para. Devolve (categoria, como_resolveu)."""
    from app.apps.erp.core.cadastros.depara import resolver
    return resolver(s, tipo_despesa)


def importar_cards(s: Session, cards: list[dict[str, Any]], usuario: Usuario, *,
                   categoria_padrao_id: Optional[int] = None,
                   obra_padrao_id: Optional[int] = None,
                   criar_fornecedor: bool = True, baixar_anexos: bool = True,
                   andamento=None) -> dict[str, Any]:
    """Cria títulos a partir dos cards. Devolve relatório detalhado —
    o que entrou, o que já existia e o que precisa de decisão humana.

    `andamento(passo, total, mensagem)` é opcional e existe para quando a
    importação roda em segundo plano: cem cards, cada um com consulta e anexos
    para baixar, levam minutos, e a pessoa precisa ver que está andando.
    """
    importados, ja_existiam, pendencias = [], [], []
    contas_criadas: list[dict[str, Any]] = []

    anexos_ignorados: list[dict[str, Any]] = []

    for indice, card in enumerate(cards, start=1):
        if andamento is not None:
            andamento(indice, len(cards), f"Card {indice} de {len(cards)}")
        d = extrair_dados(card)
        cid = d["card_id"]
        if baixar_anexos:
            for x in campos_de_anexo_desconhecidos(card):
                anexos_ignorados.append({"card": cid, **x})
        try:
            existente = s.scalars(select(Titulo).where(Titulo.ref_pipefy == cid)).first()
            if existente is not None:
                ja_existiam.append({"card": cid, "sp": existente.numero_sp})
                continue

            faltas = []
            if not d["parcelas"]:
                faltas.append("sem vencimento/valor de parcela no card")
            if not d["credor_documento"]:
                faltas.append(f"credor sem CNPJ/CPF válido no card "
                              f"(nome: {d['credor_nome'] or '—'})")
            if faltas:
                pendencias.append({"card": cid, "titulo": d["titulo_card"],
                                   "motivo": "; ".join(faltas)})
                continue

            # fornecedor: casa pelo documento; cria se autorizado
            forn = svc_forn.obter_por_documento(s, d["credor_documento"])
            if forn is None:
                if not criar_fornecedor:
                    pendencias.append({"card": cid, "titulo": d["titulo_card"],
                                       "motivo": f"fornecedor {d['credor_documento']} "
                                                 f"não cadastrado"})
                    continue
                forn = svc_forn.criar(s, {
                    "tipo_pessoa": d["credor_tipo"],
                    "cnpj_cpf": d["credor_documento"],
                    "razao_social": (d["credor_nome"] or "SEM NOME").upper(),
                    "origem": "IMPORTACAO_PIPEFY"}, usuario)

            # categoria: tipo de despesa do card → conta nova (via de-para)
            cat, como = _achar_categoria(s, d["tipo_despesa"])
            cat_id = cat.id if cat else categoria_padrao_id
            if not cat_id:
                if d.get("tipo_despesa_e_id"):
                    motivo = (f"o campo 'Tipo de Despesa' veio como ID de card "
                              f"({d['tipo_despesa']}) em vez do nome — o Pipefy não devolveu o "
                              f"rótulo do conector. Escolha a categoria padrão do lote ou "
                              f"cadastre a tradução deste ID em Configurações › Tradução.")
                else:
                    motivo = (f"tipo de despesa {d['tipo_despesa'] or '(vazio)'!r}: {como}. "
                              f"Defina a tradução em Configurações › Tradução do plano antigo.")
                pendencias.append({"card": cid, "titulo": d["titulo_card"],
                                   "tipo_despesa": d["tipo_despesa"], "motivo": motivo})
                continue

            # rateio: centros de custo → obras
            total_parcelas = sum(Decimal(p["valor"]) for p in d["parcelas"])
            rateios = []
            for r in d["rateios"]:
                obra = _achar_obra(s, r["centro_custo"])
                if obra is None:
                    continue
                rateios.append({"obra_id": obra.id,
                                "valor": str(r["valor"] or total_parcelas)})
            if not rateios:
                if obra_padrao_id:
                    rateios = [{"obra_id": obra_padrao_id, "valor": str(total_parcelas)}]
                else:
                    ccs = ", ".join(r["centro_custo"] for r in d["rateios"]) or "nenhum"
                    dica = (" (veio como ID de card, não como nome — escolha a obra padrão "
                            "do lote)" if any(r["centro_custo"].isdigit() for r in d["rateios"])
                            else "")
                    pendencias.append({"card": cid, "titulo": d["titulo_card"],
                                       "motivo": f"centro(s) de custo sem obra "
                                                 f"correspondente: {ccs}{dica}"})
                    continue
            # ajuste de centavos: rateio único fecha com o total
            if len(rateios) == 1:
                rateios[0]["valor"] = str(total_parcelas)

            # tipo interno derivado do que o card informa
            if d["tem_contrato"]:
                tipo = TipoTitulo.T4_LOCACAO
            elif d["nota_fiscal"]:
                tipo = TipoTitulo.T1_MATERIAL_NFE
            else:
                tipo = TipoTitulo.T14_EXCECAO_SEM_NOTA

            conta_id = None
            if d["forma_pagamento"] in ("PIX", "TED"):
                conta = next((c for c in forn.contas
                              if c.status == StatusConta.HOMOLOGADA
                              and c.forma.value == d["forma_pagamento"]), None)
                if conta is None:
                    # MIGRAÇÃO: a SP já existe e já foi paga/conferida no Pipefy.
                    # Exigir homologação de novo seria refazer trabalho já feito.
                    # A chave do card entra como conta homologada, marcada com a
                    # origem — para lançamentos NOVOS a exigência continua valendo.
                    conta = _conta_do_card(s, forn, d, usuario)
                    if conta is None:
                        pendencias.append({
                            "card": cid, "titulo": d["titulo_card"],
                            "motivo": f"{forn.razao_social}: forma {d['forma_pagamento']} "
                                      f"sem chave/dados bancários no card e sem conta "
                                      f"cadastrada — informe antes de importar."})
                        continue
                    contas_criadas.append({"card": cid, "credor": forn.razao_social,
                                           "chave": conta.pix_chave or
                                                    f"{conta.banco_codigo}/{conta.agencia}/{conta.conta}"})
                conta_id = conta.id

            payload = {
                "tipo": tipo.value,
                "fornecedor_id": forn.id,
                "categoria_id": cat_id,
                "descricao": d["descricao"] or d["titulo_card"],
                "valor_bruto": str(total_parcelas),
                "competencia": (d["data_solicitacao"] or d["parcelas"][0]["vencimento"]),
                "forma_pagamento": d["forma_pagamento"],
                "fornecedor_conta_id": conta_id,
                "parcelas": d["parcelas"],
                "rateios": rateios,
                "origem": "PIPEFY",
                "justificativa_excecao": (
                    f"Importado do card {cid} do Pipefy (SP {d['numero_sp_origem'] or '—'}, "
                    f"fase {d['fase']})" if tipo == TipoTitulo.T14_EXCECAO_SEM_NOTA else None),
            }
            titulo = svc_tit.criar_titulo(s, payload, usuario)
            titulo.ref_pipefy = cid
            s.flush()
            anexos = []
            if baixar_anexos:
                try:
                    anexos = baixar_anexos_do_card(s, d.get("campos_crus") or {},
                                                   titulo.id, usuario)
                except Exception as e:
                    logger.warning("Pipefy: falha ao trazer anexos do card %s (%s)", cid, e)

            importados.append({"card": cid, "sp": titulo.numero_sp,
                               "anexos": len([a for a in anexos if not a.get("erro")]),
                               "anexos_com_erro": [a for a in anexos if a.get("erro")],
                               "credor": forn.razao_social,
                               "categoria": f"{cat.codigo} · {cat.descricao}" if cat else "(padrão)",
                               "traducao": como if cat else "categoria padrão do lote",
                               "valor": float(titulo.valor_liquido),
                               "status": titulo.status.value,
                               "risco": titulo.score_risco})
            logger.info("ERP/Pipefy: card %s → %s", cid, titulo.numero_sp)
        except ErroValidacao as e:
            pendencias.append({"card": cid, "titulo": d.get("titulo_card", ""),
                               "motivo": str(e)})
        except Exception as e:  # falha inesperada não derruba o lote
            logger.exception("ERP/Pipefy: falha no card %s", cid)
            pendencias.append({"card": cid, "titulo": d.get("titulo_card", ""),
                               "motivo": f"erro inesperado: {e}"})

    return {"analisados": len(cards), "importados": importados,
            "contas_criadas": contas_criadas,
            "ja_existiam": ja_existiam, "pendencias": pendencias,
            # Campos de anexo que existem no card e este importador não
            # conhece. Vazio é o esperado; cheio significa que arquivo ficou
            # para trás, e alguém precisa saber ANTES de dar a migração por
            # concluída.
            "anexos_ignorados": anexos_ignorados}
