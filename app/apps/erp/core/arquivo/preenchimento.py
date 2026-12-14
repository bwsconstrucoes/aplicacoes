# ============================================================================
# ERP — core/arquivo/preenchimento.py
# Arquivar o documento E preencher o cadastro, num gesto só.
#
# O PEDIDO, do dono em 10/09/2026: *"gostaria de fazer uma relação entre
# cadastro de obra e arquivo de documentos. Digamos que eu vá cadastrar uma
# nova obra, ou adicionar o arquivo da CNO, ou da ordem de serviço, ART,
# aditivos etc. — gostaria que o sistema já preenchesse os campos de cadastro
# de obra e ainda arquivasse o arquivo. Dessa forma não perco tempo."*
#
# E o princípio que ele mesmo tirou disso, que vale para o sistema inteiro:
# *"matariamos duas ações... cadastros e arquivo estarem associados quando
# fizer sentido"*. É por isso que este módulo é genérico por dentro: a obra é
# o primeiro caso, colaboradores vêm depois pelo mesmo caminho.
#
# AS TRÊS REGRAS QUE SUSTENTAM ISTO
#
#   1. CADA TIPO DE DOCUMENTO SÓ PREENCHE O QUE ELE PROVA. Uma licença
#      ambiental não define o valor do contrato, por mais que a IA leia um
#      número lá dentro. A lista por tipo abaixo é uma trava, não uma
#      sugestão: o que não está nela não é gravado nem que a IA insista.
#
#   2. O QUE JÁ ESTÁ PREENCHIDO NÃO É SOBRESCRITO SOZINHO. Campo em branco a
#      leitura preenche; campo com valor diferente vira CONFLITO — os dois
#      valores aparecem lado a lado e a pessoa escolhe. Trocar calado o que
#      alguém digitou é a maneira mais rápida de o sistema perder confiança.
#
#   3. QUEM GRAVA É A PESSOA. A leitura sugere; nada vai para o cadastro sem
#      alguém confirmar. Cadastro de obra errado contamina medição, nota
#      fiscal e retenção — sai caro e demora a aparecer.
# ============================================================================
from __future__ import annotations

import logging
import re
import unicodedata
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Optional

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.apps.erp.core.comum.auditoria import ErroValidacao, registrar_evento
from app.apps.erp.db.models.cadastros import (Cargo, Colaborador, Obra,
                                              ObraAditivo, Usuario)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# O que se sabe extrair, e como cada coisa se lê
#
# (campo no cadastro) → (rótulo em português, feitio, o que pedir à IA)
# ---------------------------------------------------------------------------
CAMPOS: dict[str, tuple[str, str, str]] = {
    "cno": ("Matrícula CNO/CEI", "texto",
            "matrícula CNO ou CEI da obra, como aparece no documento"),
    "cei_obra": ("CEI da obra", "texto", "número CEI, quando vier separado do CNO"),
    "art_rrt": ("ART / RRT", "texto", "número da ART ou RRT"),
    "responsavel_tecnico": ("Responsável técnico", "texto",
                            "nome do engenheiro/arquiteto responsável técnico"),
    # ⚑ VAI PARA `rt_registro` DESDE 08/12/2026, e isto não é detalhe: o campo
    # antigo `crea_obra` saiu da tela de cadastro quando os dois lados da
    # folha passaram a ter os mesmos quatro campos. Lendo uma ART para o campo
    # velho, o número entraria no banco e NÃO apareceria em lugar nenhum.
    "rt_registro": ("Registro do responsável técnico", "texto",
                    "número do registro no CREA, no CAU ou o RNP"),
    "contrato": ("Número do contrato", "texto",
                 "número do contrato, no formato em que o órgão escreve"),
    "valor_contrato": ("Valor do contrato", "dinheiro", "valor global do contrato"),
    "objeto": ("Objeto", "texto", "objeto do contrato, em uma linha"),
    "cliente": ("Contratante", "texto",
                "nome do órgão ou empresa CONTRATANTE (o cliente), não o da construtora"),
    "cnpj_cliente": ("CNPJ do contratante", "documento",
                     "CNPJ do contratante, só dígitos"),
    "vigencia_inicio": ("Início da vigência", "data", "data em que a vigência começa"),
    "vigencia_fim": ("Fim da vigência", "data", "data em que a vigência termina"),
    "prazo_execucao_dias": ("Prazo de execução (dias)", "inteiro",
                            "prazo de execução em DIAS (converta meses para dias se preciso)"),
    "data_base_orcamento": ("Data-base do orçamento", "data",
                            "data-base do orçamento, usada para calcular reajuste"),
    "indice_reajuste": ("Índice de reajuste", "texto",
                        "índice de reajuste previsto (INCC-DI, IPCA, IGP-M…)"),
    "retencao_contratual_pct": ("Retenção contratual (%)", "percentual",
                                "percentual de retenção contratual/garantia"),
    "caucao_pct": ("Caução (%)", "percentual", "percentual de caução"),
    "ordem_servico": ("Ordem de serviço", "texto", "número da ordem de serviço"),
    "data_ordem_servico": ("Data da ordem de serviço", "data",
                           "data de emissão da ordem de serviço"),
    "data_inicio": ("Início da obra", "data",
                    "data de início dos trabalhos determinada pela ordem de serviço"),
    "seguro_garantia": ("Apólice de seguro", "texto", "número da apólice"),
    "seguro_vigencia_fim": ("Fim da vigência do seguro", "data",
                            "até quando a apólice vale"),
    "endereco": ("Endereço da obra", "texto", "logradouro do local da obra"),
    "numero_endereco": ("Número", "texto", "número do endereço da obra"),
    "bairro": ("Bairro", "texto", "bairro da obra"),
    "cep": ("CEP", "texto", "CEP da obra, só dígitos"),
    "municipio": ("Município", "texto", "município da obra"),
    "uf": ("UF", "texto", "sigla do estado da obra"),
    # A alíquota mora em `aliquota_iss_pct`. Existe uma coluna antiga chamada
    # `aliquota_iss`, que a tributação e a tela de tributação NÃO leem — usar o
    # nome antigo aqui gravaria num campo que ninguém consulta.
    "aliquota_iss_pct": ("Alíquota de ISS (%)", "percentual",
                         "alíquota de ISS do município da obra, se o documento disser"),
}

# ---------------------------------------------------------------------------
# A TRAVA: cada tipo de documento só preenche o que ele PROVA.
#
# Uma licença ambiental não define valor de contrato, por mais que haja um
# número dentro dela. Tipo que não está aqui arquiva normalmente e não
# preenche nada — que é o certo: diário de obra e projeto não são fonte de
# cadastro.
# ---------------------------------------------------------------------------
POR_TIPO: dict[str, tuple[str, ...]] = {
    "MATRICULA-CEI-CNO": ("cno", "cei_obra", "endereco", "numero_endereco",
                          "bairro", "cep", "municipio", "uf"),
    "ART": ("art_rrt", "responsavel_tecnico", "rt_registro", "endereco",
            "numero_endereco", "bairro", "cep", "municipio", "uf", "valor_contrato"),
    "CONTRATO-OBRA": ("contrato", "valor_contrato", "objeto", "cliente",
                      "cnpj_cliente", "vigencia_inicio", "vigencia_fim",
                      "prazo_execucao_dias", "data_base_orcamento",
                      "indice_reajuste", "retencao_contratual_pct", "caucao_pct",
                      "endereco", "numero_endereco", "bairro", "cep",
                      "municipio", "uf"),
    "OS": ("ordem_servico", "data_ordem_servico", "data_inicio",
           "prazo_execucao_dias"),
    "SEGURO": ("seguro_garantia", "seguro_vigencia_fim"),
    "LICENCA": ("endereco", "numero_endereco", "bairro", "cep", "municipio", "uf"),
    # ADITIVO não preenche campo: cria um aditivo, que é registro à parte —
    # o valor vigente do contrato é o original MAIS os aditivos, e sobrescrever
    # o original apagaria a história.
    "ADITIVO": (),
}

TIPOS_QUE_VIRAM_ADITIVO = ("ADITIVO",)


# ---------------------------------------------------------------------------
# A MESMA DATA NÃO SE PERGUNTA DUAS VEZES
#
# 14/09/2026, o dono olhando a tela nova: *"lá em cima tem datas do documento,
# emissão e vale até. Aí tá conflitante com a informação lá de baixo, que é
# vigência. Tá meio esquisito. Você tá me cobrando data do documento em cima e
# a informação da vigência embaixo. E tem nomenclaturas diferentes."*
#
# Ele está certo, e o defeito é meu: num contrato de obra, "até quando o
# documento vale" e "fim da vigência do contrato" **são a mesma data** — uma
# escrita na língua do arquivo, outra na língua do cadastro. Perguntar as duas,
# com nomes diferentes e em lugares diferentes, é pedir para alguém preencher
# uma e esquecer a outra — e aí o aviso da agenda e a ficha da obra divergem.
#
# Aqui fica o de-para: para estes tipos, a validade do documento SOBE para o
# bloco de datas com o nome do negócio, e o campo do cadastro sai da lista de
# baixo. Uma pergunta só, um nome só.
#
# Tipo fora desta lista (certidão, licença) continua com "Vale até": não há
# campo de cadastro correspondente, e inventar um nome seria pior.
# ---------------------------------------------------------------------------
VALIDADE_E_O_CAMPO: dict[str, str] = {
    "CONTRATO-OBRA": "vigencia_fim",
    "SEGURO": "seguro_vigencia_fim",
}

# Campos que andam JUNTO da data que subiu — o começo do que a outra termina.
# Ficar um em cima e outro embaixo é a mesma confusão, do outro lado.
COMPANHEIROS_DA_VALIDADE: dict[str, tuple[str, ...]] = {
    "CONTRATO-OBRA": ("vigencia_inicio",),
}


def _bloco_de_datas(tipo: str, extraidos: dict[str, Any], dados: dict[str, Any],
                    alvo) -> dict[str, Any]:
    """O que o bloco de datas do topo mostra, já com o nome do negócio.

    `valor` sai, em ordem: do que a leitura extraiu para o campo do cadastro;
    da validade que ela leu no documento; do que já está no cadastro. `atual`
    vai junto quando o cadastro já tem algo — a tela só troca o que está lá se
    a pessoa disser, que é a regra da casa.
    """
    campo = VALIDADE_E_O_CAMPO.get(tipo, "")
    bloco: dict[str, Any] = {
        "campo_validade": campo,
        "rotulo_validade": CAMPOS[campo][0] if campo else "Vale até",
        "valor_validade": "",
        "atual_validade": "",
        "extras": [],
        # A VIGÊNCIA EM DIAS (14/09/2026). O dono: *"a vigência, muitas vezes, é
        # colocada em dias. A gente deveria poder colocar a data exata, que tem
        # contrato que tem a data exata, ou então a quantidade de dias"*.
        #
        # É meio de ENTRADA, não dado novo: dias + data de partida dão a data
        # final, e é a data final que vale no cadastro e no aviso. Guardar
        # também o número exigiria coluna nova; o que foi digitado fica na
        # trilha de auditoria do preenchimento.
        "aceita_dias": tipo == "CONTRATO-OBRA",
        "dias": "",
        # A assinatura do contrato é a emissão dele. A leitura às vezes acha uma
        # e não a outra — vale a que existir.
        "emissao": (_converter("data", dados.get("emissao"))
                    or _converter("data", extraidos.get("data_assinatura"))
                    or ""),
    }
    if bloco["emissao"]:
        bloco["emissao"] = bloco["emissao"].isoformat()
    if not campo:
        return bloco

    dias = _inteiro(extraidos.get("vigencia_dias"))
    bloco["dias"] = str(dias) if dias else ""

    lido = _converter("data", extraidos.get(campo)) or _converter(
        "data", dados.get("validade"))
    atual = getattr(alvo, campo, None) if alvo is not None else None
    bloco["valor_validade"] = (lido or atual).isoformat() if (lido or atual) else ""
    bloco["atual_validade"] = atual.isoformat() if atual else ""

    for outro in COMPANHEIROS_DA_VALIDADE.get(tipo, ()):
        rotulo, feitio, _ = CAMPOS[outro]
        v = _converter(feitio, extraidos.get(outro)) or (
            getattr(alvo, outro, None) if alvo is not None else None)
        bloco["extras"].append({
            "campo": outro, "rotulo": rotulo, "feitio": feitio,
            "valor": v.isoformat() if hasattr(v, "isoformat") else (v or ""),
            "atual": (getattr(alvo, outro, None).isoformat()
                      if alvo is not None and getattr(alvo, outro, None) else ""),
        })
    return bloco


def _sem_os_que_subiram(tipo: str, lista: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Tira da lista de baixo o que já está sendo perguntado em cima."""
    subiram = {VALIDADE_E_O_CAMPO.get(tipo, "")}
    subiram.update(COMPANHEIROS_DA_VALIDADE.get(tipo, ()))
    return [c for c in lista if c["campo"] not in subiram]


# ---------------------------------------------------------------------------
# O MESMO PRINCÍPIO, DO LADO DAS PESSOAS
#
# Pedido do dono na mesma mensagem de 10/09/2026: *"deveremos seguir pra parte
# de colaboradores"*. Muda a lista de campos e a lista por tipo; a mecânica —
# trava por tipo, conflito desmarcado, quem grava é a pessoa — é a mesma.
#
# O CPF NÃO ESTÁ AQUI, e é decisão, não esquecimento. Ele é a identidade do
# colaborador: trocá-lo repontaria pagamento, histórico e despesa para outra
# pessoa. O documento serve para CONFERIR o CPF, não para mudá-lo — e quando
# não bate, a tela grita em vez de preencher.
# ---------------------------------------------------------------------------
CAMPOS_PESSOA: dict[str, tuple[str, str, str]] = {
    "nome": ("Nome", "texto", "nome completo da pessoa, como está no documento"),
    "matricula": ("Matrícula", "texto", "matrícula ou registro do empregado"),
    "admissao": ("Admissão", "data", "data de admissão"),
    "demissao": ("Demissão", "data", "data de desligamento"),
    "funcao_nome": ("Cargo", "texto", "cargo exercido"),
    "telefone": ("Telefone", "documento", "telefone de contato, só dígitos"),
    "regime": ("Regime", "texto", "regime de contratação: CLT, DIARISTA ou PJ"),
    "banco": ("Banco", "texto", "nome ou código do banco"),
    "agencia": ("Agência", "texto", "agência bancária"),
    "conta": ("Conta", "texto", "conta bancária, com dígito"),
    "pix_chave": ("Chave Pix", "texto", "chave Pix, quando o documento trouxer"),
}

POR_TIPO_PESSOA: dict[str, tuple[str, ...]] = {
    "DOC-IDENTIDADE": ("nome",),
    "CTPS": ("nome", "matricula", "admissao", "funcao_nome"),
    "FICHA-REGISTRO": ("nome", "matricula", "admissao", "funcao_nome", "telefone",
                       "regime", "banco", "agencia", "conta", "pix_chave"),
    "CONTRATO-TRABALHO": ("nome", "admissao", "funcao_nome", "regime"),
    "RESCISAO": ("demissao",),
    # ASO, certificado de NR e ficha de EPI não alimentam o cadastro: eles
    # valem pela VALIDADE, que já vira aviso na agenda desde a migração 051.
    "ASO": (),
    "CERTIFICADO-NR": (),
    "EPI-FICHA": (),
}

REGIMES = ("CLT", "DIARISTA", "PJ")


# ---------------------------------------------------------------------------
# A pergunta que se acrescenta à leitura
# ---------------------------------------------------------------------------
def instrucao_de_extracao() -> str:
    """O pedaço da pergunta à IA que trata dos campos do cadastro da obra."""
    linhas = [f' "{campo}": "{pedido}"' for campo, (_, _, pedido) in CAMPOS.items()]
    return """
Além disso, quando o documento for de uma OBRA, extraia o que der para o cadastro
dela, dentro de "dados_extraidos". Campo que o documento não disser fica vazio —
NUNCA deduza de outro documento nem invente:

 "dados_extraidos": {
%s,
  "vigencia_dias": "prazo de VIGÊNCIA em dias, quando o contrato disser o prazo em vez da data final (ex.: 'vigência de 365 dias'). Não confunda com o prazo de EXECUÇÃO das obras, que é outro número",
  "data_assinatura": "AAAA-MM-DD, data em que o contrato foi assinado — costuma estar no FECHO do documento, logo antes das assinaturas, e às vezes só por extenso"
 },
 "aditivo": {
   "numero": "número do termo aditivo",
   "tipo": "VALOR | PRAZO | VALOR_E_PRAZO | OUTRO",
   "valor": "0000.00 — acréscimo (ou supressão, com sinal negativo) de valor",
   "dias": "prazo acrescido em dias",
   "nova_vigencia_fim": "AAAA-MM-DD, quando o aditivo estender a vigência",
   "data_assinatura": "AAAA-MM-DD",
   "objeto": "o que o aditivo muda, em uma linha"
 }

Regras da extração:
- Valores com ponto decimal, sem "R$" e sem separador de milhar (1.234,56 → 1234.56).
- Percentual só o número (5%% → 5.00).
- O CONTRATANTE é o órgão/empresa que CONTRATA. A construtora (BWS e afins) é a
  CONTRATADA — nunca a ponha no campo do contratante.
- "aditivo" só quando o documento FOR um termo aditivo; nos outros, deixe vazio.
- Prazo em meses: converta para dias (1 mês = 30 dias) e diga isso em observacoes.
- VIGÊNCIA: o contrato pode dizer a data final OU o prazo em dias ("vigência de 365
  dias contados da assinatura"). Traga o que estiver escrito — se for o prazo, ponha
  em "vigencia_dias" e deixe "vigencia_fim" VAZIO: quem faz a conta é o sistema, com
  a data à vista de quem confere. Nunca calcule a data final você.
- A data de assinatura quase nunca está num campo com rótulo: está no fecho ("Recife,
  12 de fevereiro de 2026"), por extenso. Leia o fim do documento antes de dizer que
  não há data.""" % (
        ",\n".join(linhas))


# ---------------------------------------------------------------------------
# A EMPRESA QUE NASCE DO CARTÃO CNPJ
#
# Dono, 17/09/2026, ao ver que a obra exigia empresa: *"e eu conseguiria
# cadastrá-la a partir do Cartão CNPJ?"*. É o mesmo princípio de sempre nesta
# casa — o documento que já existe preenche o cadastro, em vez de alguém
# redigitar o que está no papel.
#
# O Cartão CNPJ (o Comprovante de Inscrição e de Situação Cadastral da Receita)
# traz tudo o que o cadastro precisa para nascer: razão social, nome fantasia,
# CNPJ, endereço completo e a situação. Inscrição estadual e municipal NÃO estão
# nele — são de outros órgãos —, e por isso não se pedem aqui: inventar uma
# inscrição é pior do que deixar em branco.
# ---------------------------------------------------------------------------
CAMPOS_EMPRESA: dict[str, tuple[str, str, str]] = {
    "razao_social": ("Razão social", "texto", "razão social ou NOME EMPRESARIAL, exatamente como está escrito"),
    "nome_fantasia": ("Nome fantasia", "texto", "título do estabelecimento (nome de fantasia), se houver"),
    "cnpj": ("CNPJ", "documento", "número de inscrição (CNPJ), só dígitos"),
    "cep": ("CEP", "texto", "CEP do endereço, só dígitos"),
    "logradouro": ("Logradouro", "texto", "logradouro, sem o número"),
    "numero": ("Número", "texto", "número do endereço"),
    "complemento": ("Complemento", "texto", "complemento do endereço, se houver"),
    "bairro": ("Bairro", "texto", "bairro ou distrito"),
    "municipio": ("Município", "texto", "município"),
    "uf": ("UF", "texto", "sigla do estado"),
    "telefone": ("Telefone", "texto", "telefone de contato, se houver"),
    "email": ("E-mail", "texto", "endereço eletrônico, se houver"),
}

POR_TIPO_EMPRESA: dict[str, tuple[str, ...]] = {
    "CARTAO-CNPJ": tuple(CAMPOS_EMPRESA),
    # Contrato social confirma razão social e endereço, mas o que vale para
    # cadastro é o que a Receita publica — por isso ele não entra aqui.
}


def instrucao_de_extracao_empresa() -> str:
    """O pedaço da pergunta à IA que trata do cadastro da EMPRESA."""
    linhas = [f' "{campo}": "{pedido}"'
              for campo, (_, _, pedido) in CAMPOS_EMPRESA.items()]
    return """
Além disso, quando o documento for o CARTÃO CNPJ (Comprovante de Inscrição e de
Situação Cadastral) ou outro documento cadastral de EMPRESA, extraia o que der
para o cadastro dela, dentro de "dados_extraidos". Campo que o documento não
disser fica vazio — NUNCA deduza nem invente:

 "dados_extraidos": {
%s,
  "situacao_cadastral": "ATIVA, SUSPENSA, INAPTA, BAIXADA — como estiver escrito",
  "abertura": "AAAA-MM-DD, data de abertura"
 }

Regras da extração:
- O CNPJ vem só com dígitos, sem ponto, barra ou traço.
- "razao_social" é o NOME EMPRESARIAL; "nome_fantasia" é o TÍTULO DO
  ESTABELECIMENTO. Quando só houver um deles, preencha o que existe e deixe o
  outro vazio — repetir o mesmo nome nos dois não ajuda ninguém.
- Inscrição estadual e municipal NÃO estão no Cartão CNPJ: deixe-as de fora.""" % (
        ",\n".join(linhas))


def sugerir_para_nova_empresa(s: Session, tipo_codigo: str,
                              dados: dict[str, Any]) -> dict[str, Any]:
    """O que este documento preencheria numa empresa que ainda vai nascer."""
    tipo = (tipo_codigo or "").strip().upper()
    permitidos = POR_TIPO_EMPRESA.get(tipo, ())
    extraidos = dados.get("dados_extraidos") or {}

    campos: list[dict[str, Any]] = []
    for campo in permitidos:
        rotulo, feitio, _ = CAMPOS_EMPRESA[campo]
        novo = _converter(feitio, extraidos.get(campo))
        if novo in (None, ""):
            continue
        campos.append({"campo": campo, "rotulo": rotulo, "feitio": feitio,
                       "valor": _mostrar(feitio, novo), "valor_atual": "",
                       "conflito": False, "marcar": True})

    marcados = {c["campo"] for c in campos}
    vazios = [{"campo": c, "rotulo": CAMPOS_EMPRESA[c][0],
               "feitio": CAMPOS_EMPRESA[c][1], "ajuda": CAMPOS_EMPRESA[c][2]}
              for c in permitidos if c not in marcados]

    # JÁ EXISTE? O CNPJ é único no banco, e descobrir isso só na hora de gravar
    # devolveria um erro seco depois de a pessoa conferir tudo.
    from app.apps.erp.db.models.cadastros import Empresa
    cnpj = _digitos(extraidos.get("cnpj")) or ""
    ja = None
    if cnpj:
        for e in s.scalars(select(Empresa)).all():
            if _digitos(e.cnpj) == cnpj:
                ja = {"id": e.id, "nome": e.nome_fantasia or e.razao_social,
                      "cnpj": e.cnpj}
                break

    situacao = _texto(extraidos.get("situacao_cadastral")) or ""
    avisos = []
    if situacao and "ATIVA" not in situacao.upper():
        avisos.append(f"O Cartão CNPJ diz que a situação cadastral é "
                      f"“{situacao}”. Empresa não ativa não emite nota.")
    if not cnpj:
        avisos.append("Não consegui ler o CNPJ. Sem ele a empresa não é criada "
                      "— digite abaixo.")
    return {"tipo": tipo, "campos": campos, "campos_vazios": vazios,
            "ja_cadastrada": ja, "situacao_cadastral": situacao,
            "avisos": avisos,
            "tipo_nao_preenche": tipo not in POR_TIPO_EMPRESA}


def instrucao_de_extracao_pessoa() -> str:
    """O pedaço da pergunta à IA que trata do cadastro do colaborador."""
    linhas = [f' "{campo}": "{pedido}"'
              for campo, (_, _, pedido) in CAMPOS_PESSOA.items()]
    return """
Além disso, quando o documento for de uma PESSOA, extraia o que der para o
cadastro dela, dentro de "dados_extraidos". Campo que o documento não disser
fica vazio — NUNCA deduza nem invente:

 "dados_extraidos": {
%s,
  "cpf": "CPF da pessoa de quem é o documento, só dígitos"
 }

Regras da extração:
- "cpf" é só para CONFERIR de quem é o documento; não é para mudar cadastro.
- "regime": CLT, DIARISTA ou PJ. Na dúvida, deixe vazio.
- Datas sempre AAAA-MM-DD.""" % (",\n".join(linhas))


# ---------------------------------------------------------------------------
# Normalizar o que veio
# ---------------------------------------------------------------------------
def _texto(v: Any) -> Optional[str]:
    t = re.sub(r"\s{2,}", " ", str(v or "")).strip()
    return t or None


def _digitos(v: Any) -> Optional[str]:
    d = re.sub(r"\D", "", str(v or ""))
    return d or None


def _data(v: Any) -> Optional[date]:
    t = str(v or "").strip()
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})", t)
    if m:
        try:
            return date(*(int(x) for x in m.groups()))
        except ValueError:
            return None
    m = re.match(r"^(\d{2})/(\d{2})/(\d{2,4})$", t)
    if m:
        d, mes, a = m.groups()
        a = a if len(a) == 4 else "20" + a
        try:
            return date(int(a), int(mes), int(d))
        except ValueError:
            return None
    return None


def _numero(v: Any) -> Optional[Decimal]:
    t = str(v or "").strip().replace("R$", "").replace(" ", "")
    if not t:
        return None
    if "," in t and "." in t:
        t = t.replace(".", "").replace(",", ".")
    elif "," in t:
        t = t.replace(",", ".")
    m = re.search(r"-?\d+(?:\.\d+)?", t)
    if not m:
        return None
    try:
        return Decimal(m.group(0))
    except InvalidOperation:
        return None


def _inteiro(v: Any) -> Optional[int]:
    n = _numero(v)
    return int(n) if n is not None else None


def _converter(feitio: str, bruto: Any):
    if feitio == "data":
        return _data(bruto)
    if feitio == "dinheiro":
        n = _numero(bruto)
        return n.quantize(Decimal("0.01")) if n is not None else None
    if feitio == "percentual":
        n = _numero(bruto)
        return n.quantize(Decimal("0.01")) if n is not None else None
    if feitio == "inteiro":
        return _inteiro(bruto)
    if feitio == "documento":
        return _digitos(bruto)
    return _texto(bruto)


def _mostrar(feitio: str, valor: Any) -> str:
    if valor in (None, ""):
        return ""
    if feitio == "data":
        return valor.strftime("%d/%m/%Y") if hasattr(valor, "strftime") else str(valor)
    if feitio in ("dinheiro", "percentual"):
        inteiro, _, dec = f"{Decimal(valor):.2f}".partition(".")
        sinal, inteiro = ("-", inteiro[1:]) if inteiro.startswith("-") else ("", inteiro)
        milhar = re.sub(r"(?<=\d)(?=(\d{3})+$)", ".", inteiro)
        return f"{sinal}{milhar},{dec}"
    return str(valor)


def _mesmo(a: Any, b: Any) -> bool:
    """Dois valores são o mesmo? Comparando texto sem acento nem caixa.

    "AV. BRASIL, 100" e "Av Brasil 100" são a mesma rua — tratá-los como
    conflito faria a tela pedir decisão sobre coisa que não mudou.
    """
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, (Decimal, int, float)) or isinstance(b, (Decimal, int, float)):
        try:
            return Decimal(str(a)) == Decimal(str(b))
        except InvalidOperation:
            pass
    return _limpo_para_comparar(a) == _limpo_para_comparar(b)


def _limpo_para_comparar(x: Any) -> str:
    """Sem acento, sem pontuação, sem caixa — para comparar texto de gente."""
    t = unicodedata.normalize("NFKD", str(x or ""))
    t = "".join(c for c in t if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]+", "", t.lower())


# ---------------------------------------------------------------------------
# Sugerir
# ---------------------------------------------------------------------------
def _vazios(permitidos, extraidos: dict[str, Any], alvo) -> list[dict[str, Any]]:
    """Os campos que este tipo preenche e que continuam SEM resposta.

    ⚠️ **Por que isto existe**, 14/09/2026: a leitura só devolvia o que achou no
    documento. Contrato que não escreve a vigência (e há muitos) simplesmente
    não mostrava o campo — e aí o arquivamento era recusado lá no fim, por
    faltar justamente a data que a tela não deixava digitar. O dono ficou preso
    nisso: *"não tem opção, não aparece o campo (…) aí era para abrir os
    campos, né?"*.

    Devolve em branco, para a tela oferecer. Nada aqui entra marcado: campo que
    a pessoa não digitar continua vazio, como estava.
    """
    fora: list[dict[str, Any]] = []
    for campo in permitidos:
        rotulo, feitio, ajuda = CAMPOS[campo]
        if _converter(feitio, extraidos.get(campo)) not in (None, ""):
            continue                      # a leitura trouxe: já está na lista
        if alvo is not None and getattr(alvo, campo, None) not in (None, ""):
            continue                      # o cadastro já tem: não se mexe aqui
        fora.append({"campo": campo, "rotulo": rotulo, "feitio": feitio,
                     "ajuda": ajuda})
    return fora


def sugerir_para_obra(s: Session, obra_id: int, tipo_codigo: str,
                      dados: dict[str, Any]) -> dict[str, Any]:
    """O que este documento preencheria no cadastro da obra.

    Nada é gravado. Devolve, campo a campo, o que a leitura achou, o que já
    está no cadastro e se há conflito — para a tela mostrar os dois lados.
    """
    obra = s.get(Obra, obra_id)
    if obra is None:
        raise ErroValidacao("Obra não encontrada.")

    permitidos = POR_TIPO.get((tipo_codigo or "").strip().upper(), ())
    extraidos = dados.get("dados_extraidos") or {}
    campos: list[dict[str, Any]] = []

    for campo in permitidos:
        rotulo, feitio, _ = CAMPOS[campo]
        novo = _converter(feitio, extraidos.get(campo))
        if novo in (None, ""):
            continue
        atual = getattr(obra, campo, None)
        vazio = atual in (None, "")
        igual = (not vazio) and _mesmo(atual, novo)
        if igual:
            continue        # nada a decidir: já está assim
        campos.append({
            "campo": campo, "rotulo": rotulo, "feitio": feitio,
            "valor": _mostrar(feitio, novo),
            "valor_atual": _mostrar(feitio, atual),
            "conflito": not vazio,
            # Campo em branco entra marcado; conflito entra DESMARCADO — o que
            # a pessoa digitou vale mais que o que a IA leu, até ela dizer o
            # contrário.
            "marcar": vazio,
        })

    aditivo = _aditivo_sugerido(tipo_codigo, dados)
    tipo_limpo = (tipo_codigo or "").strip().upper()
    return {
        "obra_id": obra.id, "obra": obra.codigo,
        "tipo": tipo_limpo,
        "campos": _sem_os_que_subiram(tipo_limpo, campos),
        # O que este tipo de documento preencheria e ninguém tem ainda — nem a
        # leitura achou, nem o cadastro tem. Vai em branco para a tela abrir.
        "campos_vazios": _sem_os_que_subiram(
            tipo_limpo, _vazios(permitidos, extraidos, obra)),
        # As datas do topo, já com o nome do negócio.
        "datas": _bloco_de_datas(tipo_limpo, extraidos, dados, obra),
        "aditivo": aditivo,
        "nada_a_preencher": not campos and aditivo is None,
        "tipo_nao_preenche": (tipo_codigo or "").strip().upper() not in POR_TIPO,
    }


def nome_para_obra(s: Session, obra_id: int, sugestao: dict[str, Any]) -> str:
    """O nome do arquivo, com o dono sendo ESTA obra.

    A leitura resolve o dono pelo que lê no documento, e acerta o registro mas
    nem sempre o APELIDO: ela pode devolver o nome da obra onde o padrão usa o
    código. O resultado era uma prévia que prometia um nome e entregava outro
    — pequeno, mas é o tipo de detalhe que faz a pessoa desconfiar do resto.
    Aqui a obra é conhecida: o nome sai dela.
    """
    from app.apps.erp.core.arquivo import catalogo, nomes

    obra = s.get(Obra, obra_id)
    codigo = (sugestao.get("tipo_codigo") or "").strip().upper()
    if obra is None or not codigo:
        return sugestao.get("nome_sugerido") or ""
    try:
        tipo = catalogo.obter(s, codigo)
    except Exception:
        return sugestao.get("nome_sugerido") or ""
    return nomes.montar(
        tipo_codigo=tipo.codigo, dono=nomes.apelido_da_obra(obra),
        referencia=(sugestao.get("referencia") or ""),
        competencia=_data((sugestao.get("competencia") or "") + "-01"
                          if len(sugestao.get("competencia") or "") == 7 else ""),
        emissao=_data(sugestao.get("emissao")),
        validade=_data(sugestao.get("validade")),
        nome_original=sugestao.get("nome_original") or "",
        por_competencia=bool(tipo.por_competencia), vence=bool(tipo.vence))


def _aditivo_sugerido(tipo_codigo: str, dados: dict[str, Any]) -> Optional[dict[str, Any]]:
    if (tipo_codigo or "").strip().upper() not in TIPOS_QUE_VIRAM_ADITIVO:
        return None
    a = dados.get("aditivo") or {}
    numero = _texto(a.get("numero"))
    valor = _converter("dinheiro", a.get("valor")) or Decimal("0.00")
    dias = _inteiro(a.get("dias")) or 0
    if not numero and not valor and not dias:
        return None
    tipo = (_texto(a.get("tipo")) or "").upper()
    if tipo not in ("VALOR", "PRAZO", "VALOR_E_PRAZO", "OUTRO"):
        tipo = ("VALOR_E_PRAZO" if (valor and dias)
                else "VALOR" if valor else "PRAZO" if dias else "OUTRO")
    return {
        "numero": numero or "", "tipo": tipo,
        "valor": _mostrar("dinheiro", valor), "valor_bruto": str(valor),
        "dias": dias,
        "nova_vigencia_fim": (_data(a.get("nova_vigencia_fim")).isoformat()
                              if _data(a.get("nova_vigencia_fim")) else ""),
        "data_assinatura": (_data(a.get("data_assinatura")).isoformat()
                            if _data(a.get("data_assinatura")) else ""),
        "objeto": _texto(a.get("objeto")) or "",
    }


# ---------------------------------------------------------------------------
# Aplicar — só o que a pessoa confirmou
# ---------------------------------------------------------------------------
def aplicar_na_obra(s: Session, obra_id: int, escolhas: dict[str, Any], *,
                    tipo_codigo: str = "", documento_id: Optional[int] = None,
                    usuario: Optional[Usuario] = None) -> dict[str, Any]:
    """Grava no cadastro os campos que a pessoa marcou. Nada além deles.

    `escolhas` é {campo: valor_em_texto}. O valor vem da TELA e não da leitura
    de propósito: a pessoa pode ter corrigido antes de confirmar, e é a
    correção dela que tem de valer.
    """
    obra = s.get(Obra, obra_id)
    if obra is None:
        raise ErroValidacao("Obra não encontrada.")
    permitidos = set(POR_TIPO.get((tipo_codigo or "").strip().upper(), ()))

    mudancas: list[str] = []
    for campo, bruto in (escolhas or {}).items():
        if campo not in permitidos:
            # A trava: nem que a tela mande, um tipo grava campo que não prova.
            raise ErroValidacao(
                f"O documento do tipo {tipo_codigo} não preenche “{campo}”.")
        rotulo, feitio, _ = CAMPOS[campo]
        novo = _converter(feitio, bruto)
        if novo in (None, ""):
            continue
        antigo = getattr(obra, campo, None)
        if _mesmo(antigo, novo):
            continue
        setattr(obra, campo, novo)
        mudancas.append(f"{rotulo}: {_mostrar(feitio, antigo) or '(vazio)'} → "
                        f"{_mostrar(feitio, novo)}")

    if mudancas:
        obra.atualizado_em = datetime.now()
        s.flush()
        registrar_evento(s, "obra", obra.id, "PREENCHIDA_POR_DOCUMENTO",
                         {"tipo": tipo_codigo, "documento_id": documento_id,
                          "mudancas": mudancas},
                         usuario.id if usuario else None)
        logger.info("ERP/arquivo: obra %s preenchida por documento %s (%d campo(s))",
                    obra.codigo, tipo_codigo, len(mudancas))
    return {"mudancas": mudancas, "quantidade": len(mudancas)}


# ---------------------------------------------------------------------------
# A OBRA QUE AINDA NÃO EXISTE
#
# Pedido do dono em 10/09/2026: *"nós havíamos conversado sobre a criação de
# obras a partir de um documento, da leitura de um documento. Então isso
# ficaria associado a obras."*
#
# É o mesmo princípio de antes — o documento arquiva E preenche —, só que aqui
# não há cadastro para completar: há cadastro para NASCER. Três diferenças que
# mudam o comportamento:
#
#   1. NÃO HÁ CONFLITO POSSÍVEL. Obra nova tem todos os campos vazios, então
#      tudo que a leitura achou entra marcado. A regra de não sobrescrever
#      continua valendo — só não tem o que sobrescrever ainda.
#
#   2. O CÓDIGO NÃO SE INVENTA. "ESCPE18" é convenção da casa, não sai de
#      documento nenhum. O sistema pede; adivinhar geraria código plausível e
#      errado, e código de obra entra em rateio, medição e nota — trocar
#      depois é caro.
#
#   3. OBRA DUPLICADA É PIOR QUE OBRA FALTANDO. Duas obras para o mesmo
#      contrato partem o histórico em dois: metade dos títulos numa, metade na
#      outra, e nenhum relatório fecha. Por isso a procura por obra parecida
#      abaixo, e por isso ela ATRAVANCA a criação até alguém dizer que sabe o
#      que está fazendo.
# ---------------------------------------------------------------------------
def sugerir_para_nova_obra(s: Session, tipo_codigo: str,
                           dados: dict[str, Any]) -> dict[str, Any]:
    """O que este documento preencheria numa obra que ainda vai ser criada."""
    tipo = (tipo_codigo or "").strip().upper()
    permitidos = POR_TIPO.get(tipo, ())
    extraidos = dados.get("dados_extraidos") or {}

    campos: list[dict[str, Any]] = []
    for campo in permitidos:
        rotulo, feitio, _ = CAMPOS[campo]
        novo = _converter(feitio, extraidos.get(campo))
        if novo in (None, ""):
            continue
        campos.append({
            "campo": campo, "rotulo": rotulo, "feitio": feitio,
            "valor": _mostrar(feitio, novo), "valor_atual": "",
            "conflito": False, "marcar": True,
        })

    aditivo = _aditivo_sugerido(tipo_codigo, dados)
    return {
        "obra_id": None, "obra": "",
        "tipo": tipo,
        "campos": _sem_os_que_subiram(tipo, campos),
        # Obra que ainda vai nascer: tudo que a leitura não trouxe está vazio.
        "campos_vazios": _sem_os_que_subiram(
            tipo, _vazios(permitidos, extraidos, None)),
        "datas": _bloco_de_datas(tipo, extraidos, dados, None),
        "aditivo": aditivo,
        "nome_sugerido": nome_de_obra_sugerido(extraidos),
        "parecidas": obras_parecidas(
            s, cno=extraidos.get("cno") or extraidos.get("cei_obra"),
            contrato=extraidos.get("contrato"),
            obra_id=dados.get("obra_id")),
        "nada_a_preencher": not campos and aditivo is None,
        "tipo_nao_preenche": tipo not in POR_TIPO,
    }


def nome_de_obra_sugerido(extraidos: dict[str, Any]) -> str:
    """Um nome de partida para a obra, tirado do que o documento diz.

    O objeto do contrato costuma ser a melhor descrição ("CONSTRUÇÃO DE CRECHE
    TIPO B NO BAIRRO X"); na falta dele, o contratante já diz mais do que um
    campo vazio. É sugestão: a tela deixa editar antes de criar.
    """
    objeto = _texto(extraidos.get("objeto")) or ""
    if objeto:
        # Primeira oração, para não virar um nome de três linhas na listagem.
        curto = re.split(r"[.;\n]", objeto)[0].strip()
        return (curto or objeto)[:120]
    cliente = _texto(extraidos.get("cliente")) or ""
    municipio = _texto(extraidos.get("municipio")) or ""
    if cliente and municipio:
        return f"{cliente} — {municipio}"[:120]
    return cliente[:120]


def obras_parecidas(s: Session, *, cno: Any = None, contrato: Any = None,
                    obra_id: Any = None) -> list[dict[str, Any]]:
    """Obras já cadastradas que podem ser ESTA — a guarda contra duplicar.

    Compara pelos dois documentos que identificam obra de verdade: a matrícula
    CNO (só os dígitos, porque cada um pontua de um jeito) e o número do
    contrato. E aceita de graça o palpite da própria leitura, que já procura
    o dono do documento entre os cadastros.

    As obras são carregadas todas e comparadas aqui, e não por WHERE: são
    dezenas, e a comparação por dígitos não se escreve em SQL sem sujar o
    banco com função de normalização. Se um dia forem milhares, aí sim.
    """
    achadas: dict[int, dict[str, Any]] = {}

    def _marcar(obra: Optional[Obra], motivo: str) -> None:
        if obra is None:
            return
        linha = achadas.setdefault(obra.id, {
            "id": obra.id, "codigo": obra.codigo, "nome": obra.nome, "motivos": []})
        if motivo not in linha["motivos"]:
            linha["motivos"].append(motivo)

    if obra_id:
        try:
            _marcar(s.get(Obra, int(obra_id)), "a leitura reconheceu esta obra no documento")
        except (TypeError, ValueError):
            pass

    cno_novo = _digitos(cno)
    contrato_novo = _limpo_para_comparar(_texto(contrato))
    if cno_novo or contrato_novo:
        for obra in s.scalars(select(Obra)).all():
            if cno_novo and _digitos(obra.cno) == cno_novo:
                _marcar(obra, f"mesma matrícula CNO ({obra.cno})")
            if cno_novo and _digitos(obra.cei_obra) == cno_novo:
                _marcar(obra, f"mesmo CEI ({obra.cei_obra})")
            if contrato_novo and _limpo_para_comparar(obra.contrato) == contrato_novo:
                _marcar(obra, f"mesmo número de contrato ({obra.contrato})")
    return list(achadas.values())


# ---------------------------------------------------------------------------
# O lado das pessoas
# ---------------------------------------------------------------------------
def _funcao_por_nome(s: Session, nome: str) -> Optional[Cargo]:
    """A função pelo nome, sem acento e sem caixa. NÃO cria a que não existe.

    Criar função a partir de uma leitura multiplicaria "PEDREIRO", "Pedreiro"
    e "Pedreiro(a)" no cadastro em um mês — e a diária de referência, que mora
    na função, viraria três diárias diferentes.
    """
    alvo = _limpo_para_comparar(nome)
    if not alvo:
        return None
    for f in s.query(Cargo).all():
        if _limpo_para_comparar(f.nome) == alvo:
            return f
    return None


def sugerir_para_colaborador(s: Session, colaborador_id: int, tipo_codigo: str,
                             dados: dict[str, Any]) -> dict[str, Any]:
    """O que este documento preencheria no cadastro do colaborador.

    Além dos campos, devolve a CONFERÊNCIA DE IDENTIDADE: o CPF que o documento
    traz contra o do cadastro. Documento da pessoa errada preenchendo cadastro
    é o pior erro possível aqui — vai parar em holerite e em pagamento.
    """
    c = s.get(Colaborador, colaborador_id)
    if c is None:
        raise ErroValidacao("Colaborador não encontrado.")

    codigo = (tipo_codigo or "").strip().upper()
    permitidos = POR_TIPO_PESSOA.get(codigo, ())
    extraidos = dados.get("dados_extraidos") or {}
    campos: list[dict[str, Any]] = []
    avisos: list[str] = []

    cpf_lido = _digitos(extraidos.get("cpf"))
    cpf_bate = None
    if cpf_lido:
        cpf_bate = _digitos(c.cpf) == cpf_lido
        if not cpf_bate:
            avisos.append(
                f"O CPF do documento ({cpf_lido}) não é o de {c.nome} "
                f"({c.cpf}). Confira se o documento é desta pessoa antes de "
                f"gravar qualquer coisa — o CPF do cadastro não é alterado por "
                f"aqui, justamente para não repontar pagamento e histórico.")

    for campo in permitidos:
        rotulo, feitio, _ = CAMPOS_PESSOA[campo]
        novo = _converter(feitio, extraidos.get(campo))
        if novo in (None, ""):
            continue

        if campo == "funcao_nome":
            f = _funcao_por_nome(s, novo)
            if f is None:
                avisos.append(
                    f"O cargo “{novo}” não está cadastrado. Cadastre-o em "
                    f"Pessoal antes, para a diária de referência valer.")
                continue
            atual = s.get(Cargo, c.cargo_id) if c.cargo_id else None
            vazio = atual is None
            if not vazio and atual.id == f.id:
                continue
            campos.append({"campo": "cargo_id", "rotulo": rotulo, "feitio": "texto",
                           "valor": f.nome, "valor_id": f.id,
                           "valor_atual": (atual.nome if atual else ""),
                           "conflito": not vazio, "marcar": vazio})
            continue

        if campo == "regime":
            novo = str(novo).strip().upper()
            if novo not in REGIMES:
                continue

        atual = getattr(c, campo, None)
        vazio = atual in (None, "")
        if (not vazio) and _mesmo(atual, novo):
            continue
        campos.append({
            "campo": campo, "rotulo": rotulo, "feitio": feitio,
            "valor": _mostrar(feitio, novo),
            "valor_atual": _mostrar(feitio, atual),
            "conflito": not vazio,
            # Com o CPF divergindo, NADA entra marcado: a dúvida é sobre de
            # quem é o documento, não sobre um campo.
            "marcar": vazio and (cpf_bate is not False),
        })

    return {
        "colaborador_id": c.id, "colaborador": c.nome, "tipo": codigo,
        "campos": campos, "avisos": avisos,
        "cpf_lido": cpf_lido or "", "cpf_confere": cpf_bate,
        "nada_a_preencher": not campos,
        "tipo_nao_preenche": codigo not in POR_TIPO_PESSOA,
    }


def sugerir_para_nova_pessoa(s: Session, tipo_codigo: str,
                            dados: dict[str, Any]) -> dict[str, Any]:
    """O que este documento preencheria numa pessoa que ainda vai ser criada.

    Existe porque o formulário de colaborador NOVO prometia um bloco para
    jogar o documento e não tinha nenhum — o caminho só existia para quem já
    estava cadastrado. A regra do dono (17/09/2026) é uma porta só: o
    documento entra DENTRO do formulário, não num botão ao lado.

    Diferença em relação à pessoa que já existe: não há CPF de cadastro contra
    o qual conferir, então o CPF lido é DEVOLVIDO para preencher o campo — mas
    continua indo para conferência de gente, como todo o resto. E a tela avisa
    quando já existe alguém com aquele CPF, que é o engano que cria pessoa
    repetida.
    """
    tipo = (tipo_codigo or "").strip().upper()
    permitidos = POR_TIPO_PESSOA.get(tipo, ())
    extraidos = dados.get("dados_extraidos") or {}

    campos: list[dict[str, Any]] = []
    for campo in permitidos:
        rotulo, feitio, _ = CAMPOS_PESSOA[campo]
        novo_valor = _converter(feitio, extraidos.get(campo))
        if novo_valor in (None, ""):
            continue
        if campo == "funcao_nome":
            f = _funcao_por_nome(s, novo_valor)
            if f is None:
                continue
            campos.append({"campo": "cargo_id", "rotulo": rotulo,
                           "feitio": "texto", "valor": f.nome, "valor_id": f.id,
                           "valor_atual": "", "conflito": False, "marcar": True})
            continue
        if campo == "regime":
            novo_valor = str(novo_valor).strip().upper()
            if novo_valor not in REGIMES:
                continue
        campos.append({
            "campo": campo, "rotulo": rotulo, "feitio": feitio,
            "valor": _mostrar(feitio, novo_valor), "valor_atual": "",
            "conflito": False, "marcar": True,
        })

    # O CPF É O ÚNICO QUE SAI DA REGRA, e sai nos dois sentidos: para a pessoa
    # que já existe ele NUNCA é gravado (trocá-lo repontaria pagamento); para a
    # que ainda não existe ele é justamente o que falta. Mas se já houver
    # alguém com ele, a tela tem de dizer ANTES — é assim que nasce cadastro
    # repetido.
    avisos: list[str] = []
    cpf_lido = _digitos(extraidos.get("cpf"))
    ja_existe = None
    if cpf_lido:
        c = s.scalars(select(Colaborador).where(
            Colaborador.cpf == cpf_lido)).first()
        if c is not None:
            ja_existe = {"id": c.id, "nome": c.nome}
            avisos.append(
                f"Já existe cadastro com este CPF: {c.nome}. Não crie outro — "
                f"abra o cadastro dela e jogue o documento lá dentro.")
        else:
            campos.insert(0, {
                "campo": "cpf", "rotulo": "CPF", "feitio": "texto",
                "valor": cpf_lido, "valor_atual": "",
                "conflito": False, "marcar": True})

    return {
        "colaborador_id": None, "colaborador": "", "tipo": tipo,
        "campos": campos, "avisos": avisos,
        "cpf_lido": cpf_lido or "", "cpf_confere": None,
        "ja_existe": ja_existe,
        "nada_a_preencher": not campos,
        "tipo_nao_preenche": tipo not in POR_TIPO_PESSOA,
    }


def aplicar_no_colaborador(s: Session, colaborador_id: int, escolhas: dict[str, Any], *,
                           tipo_codigo: str = "", documento_id: Optional[int] = None,
                           usuario: Optional[Usuario] = None) -> dict[str, Any]:
    """Grava no cadastro da pessoa o que ela confirmou. O CPF nunca."""
    c = s.get(Colaborador, colaborador_id)
    if c is None:
        raise ErroValidacao("Colaborador não encontrado.")
    codigo = (tipo_codigo or "").strip().upper()
    permitidos = set(POR_TIPO_PESSOA.get(codigo, ()))
    # `funcao_nome` (o que o documento diz) vira `cargo_id` na hora de gravar.
    # O nome do campo do DOCUMENTO não muda: é o que o leitor devolve.
    if "funcao_nome" in permitidos:
        permitidos.add("cargo_id")

    mudancas: list[str] = []
    for campo, bruto in (escolhas or {}).items():
        if campo == "cpf":
            raise ErroValidacao(
                "O CPF não é alterado por documento. Ele é a identidade do "
                "colaborador: trocá-lo repontaria pagamento e histórico para "
                "outra pessoa. Corrija no cadastro, com a conferência devida.")
        if campo not in permitidos:
            raise ErroValidacao(
                f"O documento do tipo {codigo} não preenche “{campo}”.")

        if campo == "cargo_id":
            f = s.get(Cargo, int(bruto)) if str(bruto).isdigit() else None
            if f is None:
                raise ErroValidacao("Cargo não encontrado.")
            if c.cargo_id == f.id:
                continue
            antiga = s.get(Cargo, c.cargo_id) if c.cargo_id else None
            c.cargo_id = f.id
            mudancas.append(f"Cargo: {getattr(antiga, 'nome', '(vazio)')} → {f.nome}")
            continue

        rotulo, feitio, _ = CAMPOS_PESSOA[campo]
        novo = _converter(feitio, bruto)
        if campo == "regime":
            novo = str(novo or "").strip().upper()
            if novo not in REGIMES:
                raise ErroValidacao(f"Regime desconhecido: {novo!r}.")
        if novo in (None, ""):
            continue
        antigo = getattr(c, campo, None)
        if _mesmo(antigo, novo):
            continue
        setattr(c, campo, novo)
        mudancas.append(f"{rotulo}: {_mostrar(feitio, antigo) or '(vazio)'} → "
                        f"{_mostrar(feitio, novo)}")

    # Desligamento lido do termo de rescisão fecha a situação junto: cadastro
    # com data de demissão JÁ PASSADA e situação ATIVO mente para quem monta a
    # folha. ⚠️ Data no futuro é aviso prévio e NÃO desliga — ver
    # `cadastros.pessoas.ja_saiu` (conserto de 17/11/2026).
    from app.apps.erp.core.cadastros.pessoas import ja_saiu
    if ja_saiu(c.demissao) and c.situacao == "ATIVO":
        c.situacao = "DESLIGADO"
        mudancas.append("Situação: Ativo → Desligado (a data de saída já passou)")

    if mudancas:
        c.atualizado_em = datetime.now()
        s.flush()
        registrar_evento(s, "colaborador", c.id, "PREENCHIDO_POR_DOCUMENTO",
                         {"tipo": codigo, "documento_id": documento_id,
                          "mudancas": mudancas},
                         usuario.id if usuario else None)
        logger.info("ERP/arquivo: colaborador %s preenchido por documento %s "
                    "(%d campo(s))", c.nome, codigo, len(mudancas))
    return {"mudancas": mudancas, "quantidade": len(mudancas)}


def nome_para_colaborador(s: Session, colaborador_id: int,
                          sugestao: dict[str, Any]) -> str:
    """O nome do arquivo, com o dono sendo ESTA pessoa. Mesmo motivo da obra."""
    from app.apps.erp.core.arquivo import catalogo, nomes

    c = s.get(Colaborador, colaborador_id)
    codigo = (sugestao.get("tipo_codigo") or "").strip().upper()
    if c is None or not codigo:
        return sugestao.get("nome_sugerido") or ""
    try:
        tipo = catalogo.obter(s, codigo)
    except Exception:
        return sugestao.get("nome_sugerido") or ""
    return nomes.montar(
        tipo_codigo=tipo.codigo, dono=nomes.apelido_da_pessoa(c),
        referencia=(sugestao.get("referencia") or ""),
        competencia=_data((sugestao.get("competencia") or "") + "-01"
                          if len(sugestao.get("competencia") or "") == 7 else ""),
        emissao=_data(sugestao.get("emissao")),
        validade=_data(sugestao.get("validade")),
        nome_original=sugestao.get("nome_original") or "",
        por_competencia=bool(tipo.por_competencia), vence=bool(tipo.vence))


def criar_aditivo(s: Session, obra_id: int, dados: dict[str, Any], *,
                  anexo_id: Optional[int] = None,
                  usuario: Optional[Usuario] = None) -> ObraAditivo:
    """O termo aditivo vira REGISTRO, não sobrescreve o contrato.

    O valor vigente é o original mais a soma dos aditivos. Trocar o valor
    original apagaria a história — e é justamente a história que o órgão
    pergunta quando questiona a medição.
    """
    obra = s.get(Obra, obra_id)
    if obra is None:
        raise ErroValidacao("Obra não encontrada.")
    numero = _texto(dados.get("numero"))
    if not numero:
        raise ErroValidacao(
            "O aditivo precisa do número. Sem ele não dá para saber se este é "
            "o primeiro ou o terceiro — e o valor vigente sairia errado.")

    ja = [a for a in s.query(ObraAditivo).filter(
        ObraAditivo.obra_id == obra.id, ObraAditivo.numero == numero).all()]
    if ja:
        raise ErroValidacao(
            f"O aditivo {numero} já está registrado nesta obra. Se for outro, "
            f"confira o número; se for o mesmo, o arquivo foi guardado e o "
            f"cadastro não precisa mudar.")

    valor = _converter("dinheiro", dados.get("valor")) or Decimal("0.00")
    dias = _inteiro(dados.get("dias")) or 0
    tipo = (_texto(dados.get("tipo")) or "OUTRO").upper()
    a = ObraAditivo(
        obra_id=obra.id, numero=numero, tipo=tipo, valor=valor, dias=dias,
        nova_vigencia_fim=_data(dados.get("nova_vigencia_fim")),
        data_assinatura=_data(dados.get("data_assinatura")),
        objeto=_texto(dados.get("objeto")), anexo_id=anexo_id,
        criado_por=usuario.id if usuario else None)
    s.add(a)
    s.flush()

    # A vigência nova, quando o aditivo a estende, é do CONTRATO — aí sim se
    # atualiza, porque é o fim da vigência que manda nos alertas.
    if a.nova_vigencia_fim and a.nova_vigencia_fim != obra.vigencia_fim:
        obra.vigencia_fim = a.nova_vigencia_fim
        obra.atualizado_em = datetime.now()

    registrar_evento(s, "obra", obra.id, "ADITIVO_REGISTRADO",
                     {"numero": numero, "tipo": tipo, "valor": str(valor),
                      "dias": dias}, usuario.id if usuario else None)
    logger.info("ERP/arquivo: aditivo %s registrado na obra %s", numero, obra.codigo)
    return a
