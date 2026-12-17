# -*- coding: utf-8 -*-
"""
O CADASTRO COMPLETO DA PESSOA — identificação, vínculo, dependentes e história.

Pedido do dono, 04 e 05/11/2026: tirar o cadastro de colaboradores do Pipefy e
trazer para o ERP, *"porque isso está gerando muito conflito"*.

AS LISTAS DE OPÇÕES VÊM DO PIPE, de propósito. Elas já estão acertadas com o
que a folha de pagamento espera há cinco anos — inventar outras obrigaria a
converter na saída, e conversão silenciosa é onde o número erra.

TRÊS DECISÕES DELE QUE MORAM AQUI:

1. *"colaborador e prestador tudo é no mesmo local, ou seja, todo mundo é
   colaborador"* — logo `vinculo` é um CAMPO (CTPS ou PRESTADOR), não dois
   cadastros. E *"vamos manter assim o CTPS e o prestador de serviço. E o tipo
   de contrato"*: os dois ficam, porque respondem coisas diferentes — o vínculo
   diz se há carteira assinada; o contrato, qual é o regime (CLT por tempo
   determinado, PJ, autônomo RPA…).

2. *"o RP também tem que alertar, por exemplo, se a pessoa está começando a
   digitar o cadastro, esse cadastro aqui já existe"* — `conferir_cpf()`, que a
   tela chama ENQUANTO se digita. No Pipefy o aviso vinha depois de 51 campos
   preenchidos, e o card era APAGADO.

3. *"a gente tem a base dos desligados, para a gente não refazer um cadastro que
   já existe (…) essa pessoa sai, mas ele está sendo readmitido"* —
   `readmitir()`, que abre vínculo novo sem apagar o anterior.
"""
from __future__ import annotations

import logging
import re
import unicodedata
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Optional

from sqlalchemy import select, text, update
from sqlalchemy.orm import Session

from app.apps.erp.core.comum.auditoria import ErroValidacao, registrar_evento
from app.apps.erp.db.models.cadastros import (
    Cargo, Colaborador, ColaboradorAlteracao, ColaboradorDependente,
    ColaboradorEtapa, ColaboradorVinculo, Convencao, Usuario,
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# As listas do pipe, em um lugar só
# ---------------------------------------------------------------------------
VINCULOS = ("CTPS", "PRESTADOR")
# ⚑ AS DUAS PALAVRAS, IGUAIS EM TODO LUGAR (17/11/2026). Ele: *"o ideal é
# ficar CTPS e Prestador de Serviço. Observar o impacto disso, pois as
# nomenclaturas estão diferentes."*
#
# Estavam mesmo: a tela mostrava "Carteira assinada (CTPS)" e "Prestador de
# serviço" (s minúsculo), a folha compara "CTPS" e "Prestador de Serviço", e o
# portal mostrava outra coisa. Três grafias para dois valores.
#
# ⚠️ ISTO MUDA SÓ O QUE SE LÊ. O que viaja para a folha é `VINCULO_PLANILHA`,
# logo abaixo, e ele NÃO foi tocado — tem teste prendendo cada palavra dele
# contra o que a folha compara (`test_erp_espelha_a_folha`).
VINCULO_ROTULOS = {"CTPS": "CTPS", "PRESTADOR": "Prestador de Serviço"}
# Como a PLANILHA escreve o mesmo dado (coluna D "Tipo de Cadastro" e coluna Z
# "Tipo" são a mesma coisa, confirmado por ele em 05/11/2026). A folha compara
# texto, então a palavra tem de chegar igual à que ela já lia.
VINCULO_PLANILHA = {"CTPS": "CTPS", "PRESTADOR": "Prestador de Serviço"}


def vinculo_pelo_contrato(tipo_contrato: Any) -> str:
    """O vínculo que este tipo de contrato implica, ou "" se não implica nada.

    ⚑ EXISTE PARA NÃO ADIVINHAR: a importação já confere a coerência entre os
    dois (`planilha_dp`), e o cadastro pela tela recusa valor fora da lista.
    O que sobra é o vínculo VAZIO — e aí o tipo de contrato responde sozinho.
    """
    codigo = str(tipo_contrato or "").strip().upper()
    if codigo in TIPOS_CONTRATO_PRESTADOR:
        return "PRESTADOR"
    if codigo in TIPOS_CONTRATO_CTPS:
        return "CTPS"
    return ""


def _tipo_para_a_folha(c) -> str:
    """A palavra do vínculo que vai para a folha — ver o comentário no uso."""
    vinculo = str(c.vinculo or "").strip().upper()
    if vinculo not in VINCULO_PLANILHA:
        vinculo = vinculo_pelo_contrato(getattr(c, "tipo_contrato", None))
    if not vinculo:
        logger.warning(
            "Folha: colaborador %s está sem vínculo E sem tipo de contrato — "
            "vai para a folha como CTPS por falta de informação", c.id)
        vinculo = "CTPS"
    return VINCULO_PLANILHA[vinculo]
TIPOS_CONTRATO = (
    "CLT_DETERMINADO", "CLT_INDETERMINADO", "PJ", "AUTONOMO_RPA",
    "AUTONOMO_MENSALISTA", "JOVEM_APRENDIZ", "ESTAGIO", "TEMPORARIO", "PRO_LABORE",
)
TIPO_CONTRATO_ROTULOS = {
    "CLT_DETERMINADO": "CLT (tempo determinado)",
    "CLT_INDETERMINADO": "CLT (tempo indeterminado)",
    "PJ": "PJ",
    "AUTONOMO_RPA": "Autônomo (RPA)",
    "AUTONOMO_MENSALISTA": "Autônomo mensalista",
    "JOVEM_APRENDIZ": "Jovem aprendiz",
    "ESTAGIO": "Estágio",
    "TEMPORARIO": "Temporário",
    "PRO_LABORE": "Pró-labore",
}
# ⚑ OS TIPOS DE CONTRATO QUE SE OFERECEM — e são SÓ OS DE PRESTADOR
# (15/11/2026). Ele, vendo o campo aberto para quem tem carteira: *"CTPS não
# abre tipo de contrato, porque já é CLT. Então não tem CTPS pró-labore, PJ.
# Está errado. Tem que ocultar o campo. Abre o campo só se for prestador de
# serviço."*
#
# Tem razão, e o defeito era pior que feio: dava para gravar uma pessoa de
# CARTEIRA com tipo de contrato "PJ", e aí o cadastro dizia duas coisas que se
# contradizem sobre o mesmo vínculo. Quem fosse ler depois — a folha, a
# contabilidade, um relatório — não teria como saber qual valia.
#
# As duas opções de CLT CONTINUAM na lista de valores aceitos (`TIPOS_CONTRATO`,
# acima): há gente cadastrada com elas, e apagar o valor deixaria a ficha dessa
# gente sem explicação. O que saiu foi OFERECER a escolha onde ela não existe.
TIPOS_CONTRATO_PRESTADOR = ("PJ", "AUTONOMO_RPA", "AUTONOMO_MENSALISTA",
                            "ESTAGIO", "PRO_LABORE")
# ⚑ CARTEIRA ASSINADA TAMBÉM TEM TIPO DE CONTRATO — 17/11/2026, e foi ele
# quem viu a consequência: *"se Jovem Aprendiz é CTPS, precisamos poder
# selecionar o tipo de contrato entre CLT (tempo indeterminado), CLT (tempo
# determinado) e Jovem Aprendiz."*
#
# Até aqui o campo sumia quando o vínculo era CTPS, porque eu tratava
# "carteira" como sinônimo de "CLT" — a correção dele em 15/11 (*"CTPS não
# abre tipo de contrato, porque já é CLT"*) estava certa para o que se sabia
# então. O contrato de APRENDIZAGEM quebrou a premissa: é formal, com carteira
# assinada, e NÃO é CLT. Então o campo volta para CTPS, com estas três opções.
#
# ⚠️ E `JOVEM_APRENDIZ` SAIU da lista de prestador pelo mesmo motivo: oferecê-lo
# nos dois lados deixaria a mesma pessoa cadastrável como prestador OU como
# carteira com o mesmo contrato — a contradição que a separação existe para
# impedir.
TIPOS_CONTRATO_CTPS = ("CLT_INDETERMINADO", "CLT_DETERMINADO", "JOVEM_APRENDIZ")
for _tc in TIPOS_CONTRATO_PRESTADOR + TIPOS_CONTRATO_CTPS:
    if _tc not in TIPOS_CONTRATO:
        raise ValueError(f"tipo de contrato desconhecido: {_tc}")
if set(TIPOS_CONTRATO_PRESTADOR) & set(TIPOS_CONTRATO_CTPS):
    raise ValueError("um tipo de contrato não pode ser dos dois vínculos")

SEXOS = ("M", "F")
SEXO_ROTULOS = {"M": "Masculino", "F": "Feminino"}
ESTADOS_CIVIS = ("SOLTEIRO", "CASADO", "DIVORCIADO", "VIUVO", "UNIAO_ESTAVEL")
ESTADO_CIVIL_ROTULOS = {
    "SOLTEIRO": "Solteiro(a)", "CASADO": "Casado(a)", "DIVORCIADO": "Divorciado(a)",
    "VIUVO": "Viúvo(a)", "UNIAO_ESTAVEL": "União estável",
}
ESCOLARIDADES = ("NAO_ALFABETIZADO", "INFANTIL", "FUNDAMENTAL", "MEDIO",
                 "SUPERIOR", "POS", "MESTRADO", "DOUTORADO")
ESCOLARIDADE_ROTULOS = {
    "NAO_ALFABETIZADO": "Não alfabetizado", "INFANTIL": "Educação infantil",
    "FUNDAMENTAL": "Ensino fundamental", "MEDIO": "Ensino médio",
    "SUPERIOR": "Ensino superior", "POS": "Pós-graduação",
    "MESTRADO": "Mestrado", "DOUTORADO": "Doutorado",
}
ORGAOS_RG = ("SSP", "DETRAN", "MTE", "ME")
UFS = ("AC", "AL", "AM", "AP", "BA", "CE", "DF", "ES", "GO", "MA", "MG", "MS",
       "MT", "PA", "PB", "PE", "PI", "PR", "RJ", "RN", "RO", "RR", "RS", "SC",
       "SE", "SP", "TO")
CONTRATOS_EXPERIENCIA = (
    "45+45 dias", "30+60 dias", "60+30 dias", "30+30 dias", "Sem contrato de experiência",
)
# "Cartão" na categoria de transporte quer dizer que NÃO se paga em dinheiro —
# e era a origem de pagamento em duplicidade.
# ===========================================================================
# ⚠️ A PALAVRA QUE A FOLHA DO ANÁLISE DE SPs LÊ — e ela NÃO é o rótulo da tela
#
# Pedido dele em 17/11/2026, antes de desligar a planilha:
#
#   *"Toda aquela parte de folha de pagamento do Análise de SPs faz a leitura
#    de uma série de colunas para determinar se o pagamento é de diarista, de
#    alimentação, de transporte, de gratificado ou mensalista. (…) você tem
#    que fazer essa análise e saber se o ERP está correspondente. (…) E aí não
#    pode ter falha nenhuma."*
#
# A conferência foi feita, e achou isto: a folha decide por TEXTO, comparando
# com as palavras da planilha depois de tirar acento e caixa. O ERP mandava o
# RÓTULO DA TELA, que em sete categorias de transporte é diferente:
#
#   · "Vale-transporte"            — a folha espera "Vale Transporte" (sem o
#                                     hífen). Um hífen e o auxílio diário não
#                                     era calculado.
#   · "Diário e vale-transporte"   — mesma coisa.
#   · "Cartão (não paga em dinheiro)" — a folha espera só "Cartão"; o resto é
#                                     explicação que entrou no dado.
#
# Hífen não é detalhe quando a comparação é de texto: ela é exata depois do
# acento, e "vale-transporte" nunca seria "vale transporte". O efeito é
# pagamento a menos — e, nas palavras do próprio Análise de SPs, *"ninguém
# repara num pagamento a menos tão rápido quanto num a mais"*.
#
# ⚠️ QUATRO CATEGORIAS A FOLHA NÃO RECONHECE NEM HOJE, lendo a planilha:
# "Segunda e Sexta" (9 pessoas), "Motocicleta" (9), "Veículo" e "Bicicleta".
# Elas NÃO são defeito deste mapa — a planilha escreve assim e a folha também
# não as entende; essas pessoas já ficam sem cálculo de transporte hoje.
# Levado a ele como pendência, porque a decisão é de negócio: ou a folha
# aprende essas quatro, ou essas pessoas têm outra categoria.
#
# A fonte aqui é a PLANILHA, palavra por palavra (lida em 16/11/2026 e travada
# em `tests/test_planilha_dp.py`). Quando a planilha sair de cena, esta tabela
# é o contrato entre o ERP e a folha — e o teste
# `test_folha_entende_o_que_o_ERP_manda` é quem o cobra.
# ===========================================================================
# ⚠️ "NÃO RECEBE" VIRA PALAVRA VAZIA PARA A FOLHA, e isto é escolha pensada
# (17/11/2026).
#
# A folha calcula o auxílio a partir do MODO (o texto). "Não recebe" não é um
# modo de calcular: é a ausência de auxílio. Mandar a palavra "Não recebe" para
# lá seria mandar um modo que a folha não conhece — e modo desconhecido ela
# trata como zero, o que por sorte dá o resultado certo, mas por acidente.
# Vazio diz a mesma coisa de propósito.
#
# E `para_folha` ZERA O VALOR junto quando a categoria é esta: cadastro que
# tinha valor e passou a "não recebe" não pode mandar o número velho para a
# folha, porque do outro lado não há nada que o barre.
_SEM_AUXILIO = ""
# ⚑ 04/12/2026 — "MÊS" VIROU "VALOR ÚNICO MENSAL". Ele: *"ela gera confusão,
# porque a gente tem a outra que é mensal (…) Valor Único Mensal."* Só o NOME
# muda: o código guardado no banco continua MES, então nenhuma ficha precisa
# ser reescrita — todas as que tinham "Mês" passam a mostrar o nome novo. A
# folha do Análise de SPs aceita as duas palavras (`folha_auxilio.valor_fechado`),
# porque meses já guardados lá foram gerados com "Mês".
VALOR_UNICO_MENSAL = "Valor Único Mensal"
CATEGORIA_ALIMENTACAO_PARA_FOLHA = {
    "SEG_QUI": "Segunda à Quinta", "SEG_SEX": "Segunda à Sexta",
    "MENSAL": "Mensal", "MES": VALOR_UNICO_MENSAL,
    "NAO_RECEBE": _SEM_AUXILIO,
}
CATEGORIA_TRANSPORTE_PARA_FOLHA = {
    "DIARIO": "Diário", "MENSAL": "Mensal", "MES": VALOR_UNICO_MENSAL,
    "SEG_E_SEX": "Segunda e Sexta", "VALE_TRANSPORTE": "Vale Transporte",
    "DIARIO_E_VT": "Diário e Vale Transporte", "VEICULO": "Veículo",
    "MOTOCICLETA": "Motocicleta", "BICICLETA": "Bicicleta",
    "CARTAO": "Cartão",
    "NAO_RECEBE": _SEM_AUXILIO,
}

# ⚑ "NÃO RECEBE" ENTROU EM 17/11/2026, a pedido dele: *"adicionar para ambos
# os campos a opção 'Não recebe'."*
#
# O motivo é o que a ausência de resposta não diz: campo de categoria em branco
# pode ser "ninguém preencheu ainda" OU "esta pessoa não recebe auxílio" — e as
# duas coisas pedem ação oposta do DP (correr atrás, ou deixar como está). Com
# a opção explícita, o vazio volta a significar uma coisa só: falta responder.
NAO_RECEBE = "NAO_RECEBE"
CATEGORIAS_ALIMENTACAO = ("SEG_QUI", "SEG_SEX", "MENSAL", "MES", NAO_RECEBE)
CATEGORIA_ALIMENTACAO_ROTULOS = {
    "SEG_QUI": "Segunda à quinta", "SEG_SEX": "Segunda à sexta",
    "MENSAL": "Mensal", "MES": VALOR_UNICO_MENSAL,
    NAO_RECEBE: "Não recebe",
}
# ⚑ "MES" ENTROU EM 15/11/2026, para o transporte ter o mesmo vocabulário da
# alimentação. Ele, sobre as categorias: *"renomeia mensal para mês e explica
# cada modo de cálculo — diário é dias úteis, mês é o valor cheio, mensal é 30
# ou 31 vezes o valor."*
#
# A alimentação já tinha as duas (MENSAL e MES), e são contas DIFERENTES: uma
# multiplica pelos dias do mês, a outra é fixa. O transporte tinha só MENSAL, e
# quem quisesse pagar um valor cheio de transporte não tinha como dizer isso —
# ia escolher "Mensal" e o valor sairia multiplicado.
#
# Acrescentar é barato e não desfaz nada: a coluna é TEXT (migração 086), não
# há ENUM no banco, e ninguém decide nada com um `switch` exaustivo nestes
# valores. Ficha antiga continua com o que tem.
CATEGORIAS_TRANSPORTE = ("DIARIO", "MENSAL", "MES", "SEG_E_SEX",
                         "VALE_TRANSPORTE", "DIARIO_E_VT", "VEICULO",
                         "MOTOCICLETA", "BICICLETA", "CARTAO", NAO_RECEBE)
# O QUE SAIU DE USO, e por que não sai do código (05/11/2026, dele: *"isso aqui
# a gente nem utiliza mais, cartão no transporte"*): apagar o valor deixaria sem
# explicação a ficha de quem foi cadastrado com ele, e a folha de um mês fechado
# passaria a ler vazio onde havia dado. Então ele continua existindo e some
# apenas das caixinhas de cadastro NOVO.
CATEGORIAS_TRANSPORTE_FORA_DE_USO = ("CARTAO",)
CATEGORIA_TRANSPORTE_ROTULOS = {
    "DIARIO": "Diário", "MENSAL": "Mensal", "MES": VALOR_UNICO_MENSAL,
    "SEG_E_SEX": "Segunda e sexta",
    "VALE_TRANSPORTE": "Vale-transporte", "DIARIO_E_VT": "Diário e vale-transporte",
    "VEICULO": "Veículo", "MOTOCICLETA": "Motocicleta", "BICICLETA": "Bicicleta",
    "CARTAO": "Cartão (não paga em dinheiro)",
    NAO_RECEBE: "Não recebe",
}
MEIOS_TRANSPORTE = ("NENHUM", "COLETIVO", "MOTO", "BICICLETA")
MEIO_TRANSPORTE_ROTULOS = {"NENHUM": "Nenhum", "COLETIVO": "Transporte coletivo",
                           "MOTO": "Moto", "BICICLETA": "Bicicleta"}
PARENTESCOS = ("FILHO", "CONJUGE", "ENTEADO", "PAI", "MAE", "IRMAO", "AVO", "OUTRO")
PARENTESCO_ROTULOS = {
    "FILHO": "Filho(a)", "CONJUGE": "Cônjuge", "ENTEADO": "Enteado(a)",
    "PAI": "Pai", "MAE": "Mãe", "IRMAO": "Irmão/irmã", "AVO": "Avô/avó",
    "OUTRO": "Outro",
}
FORMAS_DESLIGAMENTO = ("PEDIDO_COLABORADOR", "FIM_EXPERIENCIA",
                       "AVISO_TRABALHADO", "AVISO_INDENIZADO")
FORMA_DESLIGAMENTO_ROTULOS = {
    "PEDIDO_COLABORADOR": "A pedido do colaborador",
    "FIM_EXPERIENCIA": "Encerramento de contrato de experiência",
    "AVISO_TRABALHADO": "Demissão com aviso trabalhado",
    "AVISO_INDENIZADO": "Demissão com aviso indenizado",
}
MOTIVOS_ALTERACAO = ("MERITO", "PROMOCAO", "DISSIDIO", "ENQUADRAMENTO",
                     "CORRECAO", "TRANSFERENCIA")
MOTIVO_ALTERACAO_ROTULOS = {
    "MERITO": "Mérito", "PROMOCAO": "Promoção", "DISSIDIO": "Dissídio",
    "ENQUADRAMENTO": "Enquadramento", "CORRECAO": "Correção",
    "TRANSFERENCIA": "Transferência de obra",
}


def opcoes(s: Optional[Session] = None) -> dict[str, Any]:
    """Tudo que a tela precisa para montar as caixinhas, de uma vez."""
    def par(chaves, rotulos):
        return [{"valor": c, "rotulo": rotulos.get(c, c)} for c in chaves]
    # ⚑ AS EMPRESAS FALTAVAM AQUI — e a ficha tem uma caixinha "Empresa" que
    # lê justamente desta lista. Ou seja: a caixinha estava SEMPRE VAZIA, e o
    # único jeito de dizer a empresa era digitar o CNPJ no campo de texto ao
    # lado. Era por isso que os dois campos conviviam.
    #
    # Achado em 11/11/2026, quando ele disse: *"empresa para registro e CNPJ
    # para admissão é campo duplicado. É a mesma informação."*
    empresas = []
    if s is not None:
        empresas = [
            {"id": l["id"], "razao_social": l["razao_social"],
             "nome": l["nome_fantasia"] or l["razao_social"], "cnpj": l["cnpj"]}
            for l in s.execute(text(
                "SELECT id, razao_social, nome_fantasia, cnpj FROM empresas"
                " WHERE ativo IS NOT FALSE ORDER BY razao_social"
            )).mappings().all()]
    return {
        "empresas": empresas,
        # ⚑ AS REGRAS DE VISIBILIDADE VÃO PARA A TELA (18/11/2026), em vez de
        # escritas à mão lá dentro: uma declaração, três leitores. Ver
        # `CAMPOS_SO_SE`.
        "campos_so_se": {campo: {k: list(v) for k, v in regra.items()}
                         for campo, regra in CAMPOS_SO_SE.items()},
        "vinculos": par(VINCULOS, VINCULO_ROTULOS),
        "tipos_contrato": par(TIPOS_CONTRATO, TIPO_CONTRATO_ROTULOS),
        # ⚑ A LISTA QUE A TELA OFERECE: só os de prestador. A de cima fica
        # para LER ficha antiga (ver `TIPOS_CONTRATO_PRESTADOR`).
        "tipos_contrato_ctps": par(TIPOS_CONTRATO_CTPS, TIPO_CONTRATO_ROTULOS),
        "tipos_contrato_prestador": par(TIPOS_CONTRATO_PRESTADOR,
                                        TIPO_CONTRATO_ROTULOS),
        "sexos": par(SEXOS, SEXO_ROTULOS),
        "estados_civis": par(ESTADOS_CIVIS, ESTADO_CIVIL_ROTULOS),
        "escolaridades": par(ESCOLARIDADES, ESCOLARIDADE_ROTULOS),
        "orgaos_rg": [{"valor": o, "rotulo": o} for o in ORGAOS_RG],
        "ufs": [{"valor": u, "rotulo": u} for u in UFS],
        "contratos_experiencia": [{"valor": c, "rotulo": c} for c in CONTRATOS_EXPERIENCIA],
        "categorias_alimentacao": par(CATEGORIAS_ALIMENTACAO, CATEGORIA_ALIMENTACAO_ROTULOS),
        "categorias_transporte": [
            {"valor": c, "rotulo": CATEGORIA_TRANSPORTE_ROTULOS.get(c, c),
             "em_uso": c not in CATEGORIAS_TRANSPORTE_FORA_DE_USO}
            for c in CATEGORIAS_TRANSPORTE],
        "meios_transporte": par(MEIOS_TRANSPORTE, MEIO_TRANSPORTE_ROTULOS),
        "parentescos": par(PARENTESCOS, PARENTESCO_ROTULOS),
        "formas_desligamento": par(FORMAS_DESLIGAMENTO, FORMA_DESLIGAMENTO_ROTULOS),
        "motivos_alteracao": par(MOTIVOS_ALTERACAO, MOTIVO_ALTERACAO_ROTULOS),
        # AS ETAPAS VÃO JUNTO (05/11/2026) porque a tela de gestão filtra e
        # conta por elas, e a frase do que fazer é o que torna a etapa útil —
        # etapa sem a frase é só um código na tela.
        "etapas": [{"valor": e, "rotulo": ETAPA_ROTULOS[e],
                    "o_que_fazer": ETAPA_O_QUE_FAZER.get(e, ""),
                    "aberta": e in ETAPAS_ABERTAS} for e in ETAPAS],
        # ⚑ PARA ONDE DÁ PARA IR DE CADA ETAPA (17/11/2026). Ele: *"Como mudo
        # uma pessoa de fase/etapa?"* e *"as fases do Pipefy é para o DP saber
        # o que fazer; aqui ele fica perdido."*
        #
        # A regra existia (`mover_etapa` recusa o salto) e a tela não a
        # conhecia — então não havia botão, e a etapa era um rótulo que ninguém
        # conseguia mexer. A tela lê daqui para oferecer só os caminhos legais:
        # oferecer todos e deixar o servidor recusar seria ensinar a errar.
        "etapas_seguintes": {de: list(para)
                             for de, para in ETAPAS_SEGUINTES.items()},
    }


# ---------------------------------------------------------------------------
# Peças
# ---------------------------------------------------------------------------
def _digitos(v: Any) -> str:
    return re.sub(r"\D", "", str(v or ""))


def _sem_acento(t: Any) -> str:
    n = unicodedata.normalize("NFKD", str(t or ""))
    return "".join(c for c in n if not unicodedata.combining(c))


def pis_valido(bruto: Any) -> bool:
    """O dígito verificador do PIS/NIS (11 dígitos, módulo 11, pesos 3→2).

    Vale a conferência porque PIS errado só aparece na hora de transmitir a
    folha, semanas depois — e aí o erro já está em todo lugar.
    """
    d = _digitos(bruto)
    if len(d) != 11 or d == d[0] * 11:
        return False
    pesos = (3, 2, 9, 8, 7, 6, 5, 4, 3, 2)
    soma = sum(int(d[i]) * pesos[i] for i in range(10))
    resto = soma % 11
    return int(d[10]) == (0 if resto < 2 else 11 - resto)


def _dec(v: Any, campo: str) -> Optional[Decimal]:
    texto = str(v or "").strip().replace("R$", "").strip()
    if not texto:
        return None
    if "," in texto:
        texto = texto.replace(".", "").replace(",", ".")
    try:
        return Decimal(texto).quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError):
        raise ErroValidacao(f"Valor inválido em {campo}: {v!r}")


def _data(v: Any, campo: str) -> Optional[date]:
    texto = str(v or "").strip()
    if not texto:
        return None
    for formato in ("%Y-%m-%d", "%d/%m/%Y"):
        try:
            from datetime import datetime
            return datetime.strptime(texto, formato).date()
        except ValueError:
            continue
    raise ErroValidacao(f"Data inválida em {campo}: {v!r}. Use dia/mês/ano.")


def _booleano(v: Any) -> Optional[bool]:
    if v is None or v == "":
        return None
    if isinstance(v, bool):
        return v
    return _sem_acento(v).strip().upper() in ("1", "SIM", "TRUE", "S", "ON")


def _da_lista(v: Any, validos: tuple, campo: str) -> Optional[str]:
    texto = str(v or "").strip().upper()
    if not texto:
        return None
    if texto not in validos:
        raise ErroValidacao(f"{campo}: valor desconhecido {v!r}.")
    return texto


# ---------------------------------------------------------------------------
# O ALERTA DE DUPLICADO — enquanto se digita
# ---------------------------------------------------------------------------
def conferir_cpf(s: Session, cpf: Any) -> dict[str, Any]:
    """Esta pessoa já existe? Responde ANTES de a pessoa preencher o resto.

    Pedido do dono: *"o RP também tem que alertar, por exemplo, se a pessoa está
    começando a digitar o cadastro, esse cadastro aqui já existe"*.

    No Pipefy isto era um cenário do Make que procurava o CPF na planilha
    DEPOIS de o card ser criado, mandava e-mail e **apagava o card** — a pessoa
    perdia 51 campos preenchidos. Aqui o aviso chega no quarto dígito.

    Três respostas possíveis, e cada uma manda uma ação diferente na tela:
      · `livre`      — segue o cadastro;
      · `ativo`      — a pessoa já trabalha aqui: abrir a ficha dela, não criar;
      · `desligado`  — é READMISSÃO: trazer o cadastro de volta, sem redigitar.
    """
    from app.apps.erp.core.cadastros.validadores import cpf_valido
    d = _digitos(cpf)
    if len(d) < 11:
        return {"situacao": "incompleto"}
    if not cpf_valido(d):
        return {"situacao": "invalido",
                "aviso": "Este CPF não passa na conferência dos dígitos — confira o número."}
    c = s.scalars(select(Colaborador).where(Colaborador.cpf == d)).first()
    if c is None:
        return {"situacao": "livre"}
    # ⚠️ A RÉGUA É A ÚNICA (`ja_saiu`): até 17/11/2026 aqui era `<= hoje`, e em
    # `salvar` era "a data existe". Três lugares, três réguas. Quem sai HOJE
    # ainda trabalha hoje — então não é readmissão, é a ficha dela que abre.
    desligado = ja_saiu(c.demissao) or (
        (c.situacao or "").upper() == "DESLIGADO" and c.demissao is None)
    saida = {
        "situacao": "desligado" if desligado else "ativo",
        "colaborador_id": c.id, "nome": c.nome,
        "matricula": c.matricula or "", "obra_id": c.obra_id,
        "admissao": c.admissao.isoformat() if c.admissao else None,
        "demissao": c.demissao.isoformat() if c.demissao else None,
        "situacao_cadastro": c.situacao,
    }
    saida["aviso"] = (
        f"{c.nome} já tem cadastro e está DESLIGADO"
        + (f" desde {c.demissao:%d/%m/%Y}" if c.demissao else "")
        + ". É uma readmissão: traga o cadastro de volta em vez de criar outro."
    ) if desligado else (
        f"{c.nome} já tem cadastro e está ATIVO. Abra a ficha dela para corrigir "
        "o que precisa — dois cadastros com o mesmo CPF fazem a folha pagar duas vezes."
    )
    return saida


# ---------------------------------------------------------------------------
# Gravar
# ---------------------------------------------------------------------------
TEXTOS = (
    "matricula", "nome_mae", "nome_pai", "naturalidade", "rg", "pis",
    "ctps_numero", "ctps_serie", "cep", "logradouro", "numero_endereco",
    "complemento", "bairro", "municipio", "email", "cnpj_admissao",
    "razao_social_pj", "cnpj_pj", "contrato_experiencia", "observacao_auxilio",
    # ⚑ "REQUERENTE" SAIU EM 10/11/2026. Ele: *"requerente era assim: eu
    # solicito por alguém; aí esse alguém é o requerente. Mas vamos deixar de
    # fora por enquanto."* A COLUNA FICA — há cadastros importados com ela
    # preenchida, e apagá-los tiraria informação que já existe. O que saiu foi
    # o campo ser GRAVÁVEL pelo cadastro.
    "id_fortes", "convencao_categoria", "observacoes",
    "pix_chave", "pix_tipo", "banco", "agencia", "conta", "telefone",
)
DATAS = ("data_nascimento", "rg_emissao", "ctps_emissao", "data_inicio",
         "admissao", "demissao", "aviso_previo", "ultimo_dia")
DINHEIRO = ("salario", "valor_mes", "valor_diaria", "aux_alimentacao",
            "aux_transporte", "valor_gratificacao")
BOOLEANOS = ("ctps_digital", "primeiro_emprego", "mensalista", "recebe_gratificacao",
             "parcela_unica", "recebe_via_sp", "cesta_basica_extra", "vale_refeicao",
             "adicional_transferencia", "solicitar_salario_familia")
# `funcao_id` saiu daqui na migração 105 — virou cópia automática de
# `cargo_id` no banco, e escrever nela é recusado.
LIGACOES = ("obra_id", "cargo_id", "convencao_id", "empresa_id",
            "responsavel_id")
DA_LISTA = {
    "sexo": SEXOS, "estado_civil": ESTADOS_CIVIS, "escolaridade": ESCOLARIDADES,
    "vinculo": VINCULOS, "tipo_contrato": TIPOS_CONTRATO,
    "rg_orgao": ORGAOS_RG, "rg_uf": UFS, "ctps_uf": UFS, "uf": UFS,
    "naturalidade_uf": UFS, "categoria_alimentacao": CATEGORIAS_ALIMENTACAO,
    "categoria_transporte": CATEGORIAS_TRANSPORTE, "meio_transporte": MEIOS_TRANSPORTE,
}


# ===========================================================================
# ⚑ SAÍDA AGENDADA NÃO É SAÍDA — 17/11/2026
#
# Ele: *"pessoas que estavam com último dia trabalhado mesmo depois de hoje e
# estavam na fase Solicitações DP, quando ativei o cadastro do ERP foram
# considerados desligados."*
#
# Estava certo, e o estrago é dos piores: **gente em aviso prévio parou de
# conseguir bater ponto**. Quem cumpre aviso prévio TRABALHA — e a jornada dela
# é registro legal do REP-P, que não pode ter buraco.
#
# A causa eram quatro lugares escrevendo "DESLIGADO" ao ver que EXISTE uma data
# de saída, **sem olhar se ela já chegou**. Uma saída marcada para a semana que
# vem virava saída de ontem.
#
# A régua é a MESMA que o ponto já usava quando a base era a planilha
# (`ponto/core/registro.py`: `r.data_saida < hoje`), e é de propósito: a pessoa
# **trabalha o último dia**. Saída marcada para hoje ainda bate ponto hoje.
#
# ⚠️ Quem pergunta "já saiu?" tem de usar ESTA função. Comparar data à mão em
# mais um lugar é como os quatro apareceram.
# ===========================================================================
def ja_saiu(demissao: Optional[date], *, hoje: Optional[date] = None) -> bool:
    """A data de saída já passou? Vazia ou no futuro = a pessoa ainda trabalha."""
    if demissao is None:
        return False
    return demissao < (hoje or date.today())


def saida_agendada(demissao: Optional[date], *, hoje: Optional[date] = None) -> bool:
    """Tem saída marcada que ainda NÃO chegou — está cumprindo aviso prévio."""
    return demissao is not None and not ja_saiu(demissao, hoje=hoje)


# ===========================================================================
# ⚑ TODA ALTERAÇÃO DO CADASTRO FICA REGISTRADA — conserto de 18/11/2026
#
# Ele, depois de trocar o nome de alguém e não achar o registro:
#
#   *"Combinamos de toda alteração no cadastro ser registrada. Alterei um campo
#    e não aconteceu. TUDO precisa estar registrado no histórico. Houve uma
#    mudança no campo nome, precisa registrar quem e quando e o valor de antes
#    e o atual."*
#
# Ele tinha razão, e a falha era de duas naturezas ao mesmo tempo:
#
#   1. **O que se gravava era quase nada.** O evento "ALTERADO" guardava o nome
#      NOVO e um retrato de TRÊS campos (cargo, salário e obra). Trocar o nome
#      gravava o nome novo e nenhum "de" — ou seja, o registro existia e não
#      respondia a pergunta que ele fez: *qual era antes?*
#   2. **E não havia onde ver.** A aba "Histórico" da ficha mostra vínculos e
#      alterações salariais, que são outra coisa. O evento nunca aparecia em
#      tela nenhuma.
#
# Agora: retrato ANTES, retrato DEPOIS, e a diferença vai para a trilha campo
# por campo, com rótulo em português. A ficha mostra numa tabela.
#
# ⚠️ POR QUE O RETRATO É DE TODAS AS COLUNAS, e não de uma lista escolhida:
# lista escolhida à mão é exatamente o que falhou — ela tinha três campos e o
# cadastro tem oitenta. Toda coluna que o cadastro guarda entra, menos as
# técnicas (carimbos, foto, a própria trilha), que não são informação da
# pessoa.
# ===========================================================================
_FORA_DA_TRILHA = frozenset({
    "id", "criado_em", "atualizado_em", "foto", "foto_mime", "foto_nome",
})

# O rótulo que ele lê na tela. Sem isto a trilha diz "nome_mae" e
# "aux_alimentacao", que é linguagem de banco, não de gente.
CAMPO_ROTULOS = {
    "nome": "Nome", "cpf": "CPF", "matricula": "Matrícula",
    "data_nascimento": "Data de nascimento", "sexo": "Sexo",
    "estado_civil": "Estado civil", "escolaridade": "Escolaridade",
    "nome_mae": "Nome da mãe", "nome_pai": "Nome do pai",
    "naturalidade": "Naturalidade", "naturalidade_uf": "UF de naturalidade",
    "rg": "RG", "rg_orgao": "Órgão do RG", "rg_uf": "UF do RG",
    "rg_emissao": "Emissão do RG", "pis": "Nº do PIS",
    "ctps_numero": "Nº da CTPS", "ctps_serie": "Série da CTPS",
    "ctps_uf": "UF da CTPS", "ctps_emissao": "Emissão da CTPS",
    "ctps_digital": "CTPS digital", "primeiro_emprego": "Primeiro emprego",
    "cep": "CEP", "logradouro": "Logradouro", "numero_endereco": "Número",
    "complemento": "Complemento", "bairro": "Bairro", "municipio": "Município",
    "uf": "UF", "telefone": "Telefone", "email": "E-mail",
    "vinculo": "Vínculo", "tipo_contrato": "Tipo de contrato",
    "empresa_id": "Empresa de registro", "cnpj_admissao": "CNPJ de admissão",
    "cargo_id": "Cargo", "convencao_id": "Convenção", "obra_id": "Obra",
    "situacao": "Situação", "etapa": "Etapa", "regime": "Regime",
    "contrato_experiencia": "Contrato de experiência",
    "data_inicio": "Data de início", "admissao": "Data de admissão",
    "aviso_previo": "Data do aviso prévio", "ultimo_dia": "Último dia trabalhado",
    "demissao": "Data de saída", "salario": "Salário",
    "valor_diaria": "Valor da diária", "valor_mes": "Valor do mês",
    "mensalista": "Mensalista", "pix_tipo": "Tipo da chave Pix",
    "pix_chave": "Chave Pix", "banco": "Banco", "agencia": "Agência",
    "conta": "Conta", "observacoes": "Observações",
    "razao_social_pj": "Razão social (PJ)", "cnpj_pj": "CNPJ (PJ)",
    "id_fortes": "Código no Fortes",
    "categoria_alimentacao": "Ajuda com alimentação",
    "aux_alimentacao": "Valor da alimentação",
    "categoria_transporte": "Ajuda com transporte",
    "aux_transporte": "Valor do transporte",
    "meio_transporte": "Meio de transporte",
    "recebe_gratificacao": "Recebe gratificação",
    "valor_gratificacao": "Valor da gratificação",
    "parcela_unica": "Parcela única", "recebe_via_sp": "Recebe via SP",
    "cesta_basica_extra": "Cesta básica extra",
    "vale_refeicao": "Vale refeição",
    "adicional_transferencia": "Adicional de transferência",
    "solicitar_salario_familia": "Solicitar salário-família",
    "observacao_auxilio": "Observação do auxílio",
    "convencao_categoria": "Categoria da convenção",
    "usuario_id": "Acesso ao sistema", "responsavel_id": "Responsável",
    "requerente": "Quem pediu o cadastro", "ref_pipefy": "Card do Pipefy",
}


def rotulo_do_campo(campo: str) -> str:
    """Em português, sempre. Campo sem rótulo aparece com o nome técnico — e é
    de propósito que isso seja feio: é o aviso de que falta um rótulo."""
    return CAMPO_ROTULOS.get(campo, campo)


def _retrato(c: Colaborador) -> dict[str, str]:
    """O cadastro inteiro como texto, para comparar antes × depois."""
    return {col.name: ("" if getattr(c, col.name, None) is None
                       else str(getattr(c, col.name)))
            for col in Colaborador.__table__.columns
            if col.name not in _FORA_DA_TRILHA}


def _diferenca(antes: dict[str, str], depois: dict[str, str]) -> list[dict[str, str]]:
    """Campo por campo, o que mudou — com rótulo, de e para."""
    return [{"campo": campo, "rotulo": rotulo_do_campo(campo),
             "de": antes.get(campo, ""), "para": depois.get(campo, "")}
            for campo in depois
            if antes.get(campo, "") != depois.get(campo, "")]


def salvar(s: Session, dados: dict[str, Any], usuario: Usuario) -> Colaborador:
    """Cria ou atualiza o cadastro. O CPF é a identidade e não se troca."""
    from app.apps.erp.core.cadastros.validadores import cpf_valido

    cpf = _digitos(dados.get("cpf"))
    if not cpf_valido(cpf):
        raise ErroValidacao("CPF inválido.")
    nome = " ".join(str(dados.get("nome") or "").split())
    if len(nome) < 4:
        raise ErroValidacao("Informe o nome completo.")

    c = s.scalars(select(Colaborador).where(Colaborador.cpf == cpf)).first()
    novo = c is None
    if novo:
        c = Colaborador(cpf=cpf, nome=nome)
        s.add(c)
    # O RETRATO VEM ANTES DE QUALQUER MUDANÇA, inclusive do nome — era aqui que
    # a troca de nome se perdia: `c.nome = nome` já tinha rodado.
    antes = {} if novo else _retrato(c)
    c.nome = nome

    if "pis" in dados and _digitos(dados["pis"]) and not pis_valido(dados["pis"]):
        raise ErroValidacao("PIS/NIS inválido — confira os 11 dígitos.")

    for campo in TEXTOS:
        if campo in dados:
            setattr(c, campo, (str(dados[campo]).strip() or None))
    admissao_antes = c.admissao
    for campo in DATAS:
        if campo in dados:
            setattr(c, campo, _data(dados[campo], campo))
    # ⚑ A ADMISSÃO CONFIRMADA PELO DP ACOMPANHA O VÍNCULO ABERTO (25/11/2026).
    # O pré-cadastro nasce com a admissão igual ao início (é o que a obra
    # informou); quando o DP confirma outra — dia 1º ou 16, para entrar na
    # quinzena —, o vínculo que nasceu junto tem de mudar também, senão
    # férias e rescisão contariam do dia errado. Só mexe no vínculo que tinha
    # a data antiga: vínculo de outra história não é tocado aqui.
    if (not novo and c.admissao and admissao_antes
            and c.admissao != admissao_antes):
        s.execute(update(ColaboradorVinculo)
                  .where(ColaboradorVinculo.colaborador_id == c.id,
                         ColaboradorVinculo.demissao.is_(None),
                         ColaboradorVinculo.admissao == admissao_antes)
                  .values(admissao=c.admissao))
    for campo in DINHEIRO:
        if campo in dados:
            setattr(c, campo, _dec(dados[campo], campo))
    for campo in BOOLEANOS:
        if campo in dados:
            setattr(c, campo, _booleano(dados[campo]))
    for campo, validos in DA_LISTA.items():
        if campo in dados:
            setattr(c, campo, _da_lista(dados[campo], validos, campo))
    # Escolher "—" tem de DESLIGAR o vínculo, não manter o antigo (a lição de
    # 22/09/2026, em `pessoal.salvar_colaborador`).
    for campo in LIGACOES:
        if campo in dados:
            bruto = dados[campo]
            setattr(c, campo, int(bruto) if bruto not in (None, "", 0, "0") else None)
    # ⚑ O CNPJ DE ADMISSÃO SEGUE A EMPRESA, e não o contrário.
    #
    # Ele, em 11/11/2026: *"empresa para registro e CNPJ para admissão é campo
    # duplicado. É a mesma informação."* Eram duas colunas para um fato só, e
    # o código já tratava assim — `core/contabilidade.py` faz `c.empresa_id or
    # c.cnpj_admissao`, ou seja, tenta uma e cai na outra.
    #
    # Escolhida a empresa, o CNPJ vem do cadastro dela. Quem NÃO manda empresa
    # (a importação de planilha, a importação do Pipefy, o pedido que vem da
    # obra com o CNPJ numa caixinha) continua podendo mandar o texto — senão a
    # correção aqui quebraria três caminhos que funcionam.
    if dados.get("empresa_id"):
        da_empresa = s.execute(
            text("SELECT cnpj FROM empresas WHERE id = :i"),
            {"i": int(dados["empresa_id"])}).scalar()
        if da_empresa and str(da_empresa).strip():
            c.cnpj_admissao = str(da_empresa).strip()

    if "situacao" in dados:
        c.situacao = (str(dados["situacao"]).strip().upper() or "ATIVO")
    if "regime" in dados:
        c.regime = (str(dados["regime"]).strip() or "CLT")

    # A SITUAÇÃO SEGUE A DATA, e não o contrário: quem tem demissão lançada está
    # desligado, mesmo que alguém esqueça de trocar a caixinha.
    #
    # ⚠️ MAS SÓ DEPOIS QUE A DATA CHEGA — ver `ja_saiu` acima. Até 17/11/2026
    # esta linha olhava só se a data EXISTIA, e tirou do ponto quem estava
    # cumprindo aviso prévio.
    # ⚠️ `or "ATIVO"` e não `or ""`: num cadastro NOVO a situação ainda é nula
    # em memória (o "ATIVO" é padrão do banco e só chega no flush), e com `or
    # ""` a comparação dava falso — a regra não valia para cadastro novo. Era
    # como alguém já desligado entrava pela importação com a caixinha em ATIVO.
    if ja_saiu(c.demissao) and (c.situacao or "ATIVO").upper() == "ATIVO":
        c.situacao = "DESLIGADO"
    # O vínculo nasce CTPS quando ninguém disse — é o caso da esmagadora
    # maioria, e deixar nulo faria a folha ter de adivinhar.
    if novo and not c.vinculo:
        c.vinculo = "CTPS"
    # CADASTRO NOVO NASCE NA PRIMEIRA ETAPA, e tem de ser assim: é o formulário
    # inicial chegando, que ainda não foi conferido por ninguém. A IMPORTAÇÃO
    # passa `etapa="CONCLUIDO"` de propósito — aquelas 575 pessoas já trabalham
    # e já recebem, e colocá-las em conferência criaria no primeiro dia uma fila
    # de trabalho falsa com a empresa inteira dentro.
    if "etapa" in dados:
        pedida = str(dados["etapa"] or "").strip().upper()
        if pedida and pedida not in ETAPAS:
            raise ErroValidacao("Etapa desconhecida.")
        if pedida:
            c.etapa = pedida
    elif novo:
        c.etapa = "CADASTRO_INICIAL"

    # =======================================================================
    # ⚑ A SITUAÇÃO ARRASTA A ETAPA — e isto é CONSERTO de 17/11/2026.
    #
    # Ele achou na tela: *"se eu clico na etapa Concluído + Situação Só
    # desligados aparece gente. (…) 25. Tá errado."*
    #
    # Estava errado mesmo, e o jeito de ficar errado é este: "etapa" e
    # "situação" são campos independentes de propósito (etapa = o que falta
    # FAZER no cadastro; situação = a pessoa está na empresa?), e cada
    # importação mexia num sem olhar o outro. Resultado: 25 pessoas com o
    # cadastro "Concluído" e a pessoa fora da empresa — duas afirmações que
    # não podem ser verdade juntas.
    #
    # Independentes NÃO quer dizer livres. Há três combinações impossíveis, e
    # em todas a SITUAÇÃO é que manda, porque é ela que decide folha e ponto:
    #
    #   · fora da empresa  ⇒ a etapa é "Desligado" (não há mais o que fazer);
    #   · afastada         ⇒ a etapa é "Afastado";
    #   · de volta à ativa ⇒ a etapa sai de "Desligado"/"Afastado".
    #
    # "Cancelado" fica de fora da arrumação: é cadastro que nunca virou gente
    # na empresa, e a situação dele é desligado por consequência, não por ter
    # saído. Mexer nele apagaria essa diferença.
    # ⚑ A ARRUMAÇÃO NÃO PASSA POR CIMA DE UMA ETAPA DITA — conserto de
    # 17/11/2026, e ele achou o sintoma: *"eu pedi para que todos que tivessem
    # Solicitações DP fossem na contabilidade, não foram. Apenas uma parte, só
    # 12 de 43."*
    #
    # Eram 31 pessoas com data de saída. A importação mandava a etapa certa
    # (Solicitações, vinda da fase) E a situação DESLIGADO (vinda da data), e
    # esta arrumação, logo depois, trocava a etapa por "Desligado" — apagando
    # a informação que a fase acabou de dar.
    #
    # E ele está certo de querer as 43 lá: alguém que saiu e tem cadastro por
    # finalizar É trabalho pendente do DP. É exatamente para isso que a etapa
    # "Solicitações" existe.
    #
    # Então: quem DISSE a etapa manda. A arrumação só age quando ninguém disse
    # — que é o caso do desligamento pela tela (`desligar`), onde a etapa tem
    # mesmo de seguir a situação.
    etapa_foi_dita = bool(str(dados.get("etapa") or "").strip())
    agora = (c.situacao or "ATIVO").upper()
    etapa_agora = (c.etapa or "CONCLUIDO").upper()
    if etapa_agora != "CANCELADO" and not etapa_foi_dita:
        if agora == "DESLIGADO" and etapa_agora != "DESLIGADO":
            c.etapa = "DESLIGADO"
        elif agora == "AFASTADO" and etapa_agora != "AFASTADO":
            c.etapa = "AFASTADO"
        elif agora == "ATIVO" and etapa_agora in ("DESLIGADO", "AFASTADO"):
            # Voltou para a ativa: o cadastro volta para a fila do DP, que é o
            # mesmo caminho da readmissão — e não direto para "concluído",
            # porque alguém tem de olhar o que mudou.
            #
            # ⚠️ ERA "EM_CONFERENCIA", e isso virou defeito em 17/11/2026,
            # quando "Conferência" foi fundida na "Inicial" (migração 107): o
            # código saiu de `ETAPAS` e **não tem coluna no quadro**. Quem
            # voltasse para a ativa caía numa etapa que a tela não mostra —
            # desaparecia da fila do DP sem ninguém notar.
            c.etapa = "CADASTRO_INICIAL"

    s.flush()

    # O PRIMEIRO VÍNCULO nasce com o cadastro: sem ele, a primeira readmissão
    # não teria o que fechar, e a história começaria pela metade.
    if novo and (c.admissao or c.data_inicio):
        s.add(ColaboradorVinculo(
            colaborador_id=c.id, vinculo=c.vinculo or "CTPS",
            tipo_contrato=c.tipo_contrato, empresa_id=c.empresa_id,
            cnpj_admissao=c.cnpj_admissao, cargo_id=c.cargo_id,
            convencao_id=c.convencao_id, obra_id=c.obra_id, salario=c.salario,
            matricula=c.matricula, admissao=c.admissao or c.data_inicio,
            demissao=c.demissao, usuario_id=usuario.id if usuario else None))
        # O FLUSH AQUI NÃO É ENFEITE: a sessão do ERP é `autoflush=False`, então
        # objeto pendente não aparece em consulta. Sem isto, quem chama `salvar`
        # e em seguida `vinculo_aberto` na MESMA transação — o atendimento de um
        # pedido de cadastro na fila do DP faz exatamente isso — não acharia o vínculo
        # que acabou de nascer, e abriria um segundo.
        s.flush()

    if novo:
        s.add(ColaboradorEtapa(
            colaborador_id=c.id, de=None, para=c.etapa or "CADASTRO_INICIAL",
            motivo="cadastro criado",
            usuario_id=usuario.id if usuario else None, automatico=True))
        s.flush()

    # ⚠️ O `flush` TEM DE VIR ANTES DO RETRATO DE DEPOIS: valor convertido pelo
    # banco (data, numérico) só fica igual ao que ficou gravado depois dele, e
    # sem isso a trilha mostraria diferença onde não houve.
    s.flush()
    mudou = [] if novo else _diferenca(antes, _retrato(c))
    # Gravar sem mudança nenhuma não vira linha na trilha: abrir e fechar o
    # formulário encheria o histórico de "alterado" sem nada alterado, e aí
    # ninguém mais acha a alteração de verdade no meio.
    if novo or mudou:
        registrar_evento(s, "colaborador", c.id, "CRIADO" if novo else "ALTERADO",
                         {"nome": c.nome, "cpf": c.cpf, "mudou": mudou},
                         usuario.id if usuario else None)
    return c


# ---------------------------------------------------------------------------
# Dependentes
# ---------------------------------------------------------------------------
def salvar_dependente(s: Session, colaborador_id: int, dados: dict[str, Any],
                      usuario: Usuario) -> ColaboradorDependente:
    c = s.get(Colaborador, colaborador_id)
    if c is None:
        raise ErroValidacao("Colaborador não encontrado.")
    nome = " ".join(str(dados.get("nome") or "").split())
    if len(nome) < 3:
        raise ErroValidacao("Informe o nome do dependente.")
    parentesco = _da_lista(dados.get("parentesco"), PARENTESCOS, "parentesco")
    if not parentesco:
        raise ErroValidacao("Informe o parentesco.")
    cpf = _digitos(dados.get("cpf")) or None
    if cpf:
        from app.apps.erp.core.cadastros.validadores import cpf_valido
        if not cpf_valido(cpf):
            raise ErroValidacao("CPF do dependente inválido.")
    d = None
    if dados.get("id"):
        d = s.get(ColaboradorDependente, int(dados["id"]))
        if d is None or d.colaborador_id != c.id:
            raise ErroValidacao("Dependente não encontrado.")
    if d is None:
        d = ColaboradorDependente(colaborador_id=c.id, nome=nome, parentesco=parentesco)
        s.add(d)
    d.nome, d.parentesco = nome, parentesco
    d.data_nascimento = _data(dados.get("data_nascimento"), "data_nascimento")
    d.cpf = cpf
    d.salario_familia = bool(_booleano(dados.get("salario_familia")))
    d.dependente_ir = bool(_booleano(dados.get("dependente_ir")))
    d.observacoes = (str(dados.get("observacoes") or "").strip() or None)
    s.flush()
    registrar_evento(s, "colaborador", c.id, "DEPENDENTE_SALVO",
                     {"nome": d.nome, "parentesco": d.parentesco},
                     usuario.id if usuario else None)
    return d


def excluir_dependente(s: Session, colaborador_id: int, dependente_id: int,
                       usuario: Usuario) -> None:
    d = s.get(ColaboradorDependente, dependente_id)
    if d is None or d.colaborador_id != colaborador_id:
        raise ErroValidacao("Dependente não encontrado.")
    registrar_evento(s, "colaborador", colaborador_id, "DEPENDENTE_EXCLUIDO",
                     {"nome": d.nome, "parentesco": d.parentesco},
                     usuario.id if usuario else None)
    s.delete(d)


# ---------------------------------------------------------------------------
# Desligar, readmitir e trocar o vínculo
# ---------------------------------------------------------------------------
def vinculo_aberto(s: Session, colaborador_id: int) -> Optional[ColaboradorVinculo]:
    return s.scalars(select(ColaboradorVinculo).where(
        ColaboradorVinculo.colaborador_id == colaborador_id,
        ColaboradorVinculo.demissao.is_(None))).first()


def desligar(s: Session, colaborador_id: int, dados: dict[str, Any],
             usuario: Usuario) -> Colaborador:
    """Fecha o vínculo de hoje. Não apaga nada."""
    c = s.get(Colaborador, colaborador_id)
    if c is None:
        raise ErroValidacao("Colaborador não encontrado.")
    saida = _data(dados.get("data_saida") or dados.get("demissao"), "data de saída")
    if saida is None:
        raise ErroValidacao("Informe a data de saída.")
    forma = _da_lista(dados.get("forma_desligamento"), FORMAS_DESLIGAMENTO,
                      "forma de desligamento")
    # ⚑ SAÍDA MARCADA PARA O FUTURO NÃO DESLIGA HOJE (17/11/2026). A pessoa
    # cumpre o aviso prévio trabalhando: continua batendo ponto, continua na
    # folha e continua com acesso. O que se grava agora são as DATAS; a
    # situação vira "desligado" quando o dia chegar — e quem percebe isso sem
    # ninguém apertar nada é o próprio ponto, que compara a data com hoje.
    c.demissao = saida
    if ja_saiu(saida):
        c.situacao = "DESLIGADO"
    c.aviso_previo = _data(dados.get("aviso_previo"), "aviso prévio") or c.aviso_previo
    c.ultimo_dia = _data(dados.get("ultimo_dia"), "último dia") or c.ultimo_dia
    v = vinculo_aberto(s, c.id)
    if v is not None:
        v.demissao, v.forma_desligamento = saida, forma
        v.aviso_previo, v.ultimo_dia = c.aviso_previo, c.ultimo_dia
        v.motivo = (str(dados.get("motivo") or "").strip() or None)
    s.flush()
    # A ETAPA ANDA COM A SITUAÇÃO aqui, porque desligar encerra o trabalho sobre
    # este cadastro — e deixar a etapa para trás faria a pessoa continuar na
    # fila do DP depois de sair da empresa.
    #
    # ⚠️ Com a saída AGENDADA a etapa fica onde está: o cadastro de quem está
    # cumprindo aviso prévio é trabalho pendente do DP, não trabalho encerrado.
    if ja_saiu(saida) and (c.etapa or "").upper() != "DESLIGADO":
        c.etapa = "DESLIGADO"
        s.add(ColaboradorEtapa(
            colaborador_id=c.id, de=None, para="DESLIGADO",
            motivo="desligamento lançado", automatico=True,
            usuario_id=usuario.id if usuario else None))
        s.flush()
    registrar_evento(s, "colaborador", c.id,
                     "DESLIGADO" if ja_saiu(saida) else "DESLIGAMENTO_AGENDADO",
                     {"data_saida": str(saida), "forma": forma,
                      "motivo": dados.get("motivo"),
                      "agendado": not ja_saiu(saida)},
                     usuario.id if usuario else None)
    # O acesso ao sistema cai junto com a saída, não antes: quem cumpre aviso
    # prévio ainda precisa do portal e do "Meu ponto".
    if ja_saiu(saida):
        bloquear_acesso(s, c, usuario, motivo="desligamento")
    return c


# ---------------------------------------------------------------------------
# O ACESSO AO SISTEMA DA PESSOA — migração 096
#
# Ele, em 09/11/2026: *"nosso cadastro tem o cadastro de colaboradores, tem o
# cadastro de usuários do sistema. É para haver uma correlação entre isso aí
# (…) quando uma pessoa for desativada do cadastro, for demitido, sair da
# empresa, a gente precisaria automaticamente bloquear o acesso dela."*
#
# ⚑ ESTE É O TIPO DE COISA QUE NINGUÉM LEMBRA DE FAZER À MÃO, e cujo
# esquecimento não aparece: o ex-colaborador continua entrando, vendo obra,
# vendo pagamento, e ninguém descobre porque nada quebra. Automático é a única
# forma que funciona.
#
# O QUE O BLOQUEIO FAZ: desliga o operador (`ativo = False`). **Não apaga.**
# Apagar levaria junto a autoria de tudo o que a pessoa lançou — e "quem
# aprovou este pagamento?" viraria uma pergunta sem resposta.
# ---------------------------------------------------------------------------
def bloquear_acesso(s: Session, c: Colaborador, usuario: Optional[Usuario],
                    *, motivo: str) -> bool:
    """Desliga o acesso ao ERP de quem saiu. Devolve se havia o que desligar."""
    uid = getattr(c, "usuario_id", None)
    if not uid:
        return False
    operador = s.get(Usuario, uid)
    if operador is None or not operador.ativo:
        return False
    operador.ativo = False
    s.flush()
    registrar_evento(s, "usuario", operador.id, "ACESSO_BLOQUEADO",
                     {"motivo": motivo, "colaborador_id": c.id},
                     usuario.id if usuario else None)
    registrar_evento(s, "colaborador", c.id, "ACESSO_BLOQUEADO",
                     {"motivo": motivo, "usuario_id": operador.id},
                     usuario.id if usuario else None)
    logger.info("ERP/pessoas: acesso do operador %s bloqueado por %s",
                operador.id, motivo)
    return True


def ligar_ao_operador(s: Session, colaborador_id: int, usuario_id: Optional[int],
                      usuario: Optional[Usuario]) -> Colaborador:
    """Diz que este colaborador É este operador do ERP (ou desfaz a ligação).

    ⚑ RECUSA LIGAR UM OPERADOR QUE JÁ É DE OUTRA PESSOA. Dois colaboradores
    apontando para o mesmo login fariam o desligamento de um derrubar o acesso
    do outro — e o banco tem índice único justamente por isso; aqui a recusa
    vem com recado de gente em vez de erro de banco.
    """
    c = s.get(Colaborador, colaborador_id)
    if c is None:
        raise ErroValidacao("Colaborador não encontrado.")
    if usuario_id in (None, "", 0):
        c.usuario_id = None
        s.flush()
        registrar_evento(s, "colaborador", c.id, "ACESSO_DESVINCULADO", {},
                         usuario.id if usuario else None)
        return c
    uid = int(usuario_id)
    operador = s.get(Usuario, uid)
    if operador is None:
        raise ErroValidacao("Operador não encontrado.")
    dono = s.execute(text("""
        SELECT id, nome FROM colaboradores
         WHERE usuario_id = :u AND id <> :c"""),
        {"u": uid, "c": c.id}).mappings().first()
    if dono is not None:
        raise ErroValidacao(
            f"Este acesso já é de {dono['nome']}. Um login é de uma pessoa só.")
    c.usuario_id = uid
    s.flush()
    registrar_evento(s, "colaborador", c.id, "ACESSO_VINCULADO",
                     {"usuario_id": uid, "email": operador.email},
                     usuario.id if usuario else None)
    return c


# A regra da empresa (20/11/2026): voltou em até 1 ano, sem experiência.
DIAS_READMISSAO_SEM_EXPERIENCIA = 365
SEM_EXPERIENCIA = "Sem contrato de experiência"


def readmissao_sem_experiencia(s: Session, colaborador_id: int,
                               admissao: Optional[date] = None) -> Optional[date]:
    """A saída anterior de carteira, se a pessoa está voltando em até 1 ano
    (e por isso entra sem experiência); senão None."""
    admissao = admissao or date.today()
    saida = s.execute(text("""
        SELECT max(demissao) FROM colaborador_vinculos
         WHERE colaborador_id = :c AND demissao IS NOT NULL
           AND UPPER(COALESCE(vinculo, 'CTPS')) = 'CTPS'
           AND demissao < :a"""), {"c": colaborador_id, "a": admissao}).scalar()
    if saida and (admissao - saida).days <= DIAS_READMISSAO_SEM_EXPERIENCIA:
        return saida
    return None


def _readmissao_de_quem_ja_esta_ativo(s: Session, c: "Colaborador",
                                      vinculo: "ColaboradorVinculo", admissao: date,
                                      dados: dict[str, Any],
                                      usuario: Optional[Usuario]) -> "Colaborador":
    """A pessoa já está ativa, com o vínculo aberto: nada a readmitir. O que o
    pedido trouxe de cargo, obra e pagamento atualiza o cadastro e o vínculo."""
    antes = _retrato(c)
    if dados.get("cargo_id"):
        c.cargo_id = vinculo.cargo_id = int(dados["cargo_id"])
    if dados.get("obra_id"):
        c.obra_id = vinculo.obra_id = int(dados["obra_id"])
    if (c.vinculo or "").upper() == "PRESTADOR":
        diaria = _dec(dados.get("valor_diaria"), "valor da diária")
        mes = _dec(dados.get("valor_mes"), "valor do mês")
        if diaria is not None:
            c.valor_diaria = diaria
        if mes is not None:
            c.valor_mes = mes
    else:
        if dados.get("convencao_id"):
            c.convencao_id = vinculo.convencao_id = int(dados["convencao_id"])
        sal = _dec(dados.get("salario"), "salário")
        if sal is not None:
            c.salario = vinculo.salario = sal
    s.flush()
    mudou = _diferenca(antes, _retrato(c))
    if mudou:
        registrar_evento(s, "colaborador", c.id, "ALTERADO",
                         {"nome": c.nome, "cpf": c.cpf, "mudou": mudou,
                          "por": "pedido de readmissão de quem já estava ativo"},
                         usuario.id if usuario else None)
    registrar_evento(s, "colaborador", c.id, "READMISSAO_SEM_NOVO_VINCULO",
                     {"admissao_pedida": str(admissao),
                      "motivo": (f"já estava ativo, com o vínculo de "
                                 f"{vinculo.admissao:%d/%m/%Y} aberto — a "
                                 "readmissão não abriu vínculo novo")},
                     usuario.id if usuario else None)
    return c


def readmitir(s: Session, colaborador_id: int, dados: dict[str, Any],
              usuario: Usuario) -> Colaborador:
    """Traz a pessoa de volta SEM apagar a passagem anterior.

    O dono: *"a gente tem a base dos desligados, para a gente não refazer um
    cadastro que já existe (…) a gente só procura a pessoa e seleciona"*.

    O que muda: o cadastro volta a ATIVO com a admissão nova, e nasce um vínculo
    NOVO apontando para o anterior. O que NÃO muda: o vínculo antigo continua
    lá, com a demissão dele — é o que a rescisão e o INSS perguntam.
    """
    c = s.get(Colaborador, colaborador_id)
    if c is None:
        raise ErroValidacao("Colaborador não encontrado.")
    admissao = _data(dados.get("admissao") or dados.get("data_inicio"), "admissão")
    if admissao is None:
        raise ErroValidacao("Informe a data de admissão da readmissão.")
    anterior = s.scalars(select(ColaboradorVinculo).where(
        ColaboradorVinculo.colaborador_id == c.id).order_by(
        ColaboradorVinculo.admissao.desc())).first()
    # ⚑ O VÍNCULO ABERTO DE QUEM O CADASTRO DIZ QUE SAIU (14/12/2026). O DP,
    # atendendo a readmissão de um prestador achado em "Desligado": *"Ele está
    # dizendo que o colaborador ainda está com o vínculo aberto desde uma
    # determinada data. Desligue antes de readmitir. Então está conflituoso."*
    # A pessoa chegou a "Desligado" por um caminho que mexe no CADASTRO e não
    # fecha o vínculo (a virada do dia pela data de saída, a exclusão recusada
    # por haver batida de ponto, o quadro de etapas) — e a readmissão
    # mandava desligar quem já estava desligado. Agora:
    #   · o cadastro diz que saiu → o vínculo é fechado aqui, na data de saída
    #     do cadastro (ou, sem ela, na véspera da readmissão), e a trilha diz;
    #   · o cadastro diz que está ATIVO (alguém já o trouxe de volta pelo
    #     quadro) → não há o que readmitir: o vínculo aberto continua, o que
    #     o pedido trouxe atualiza o cadastro, e a trilha diz.
    if anterior is not None and anterior.demissao is None:
        saiu = ((c.situacao or "").upper() == "DESLIGADO"
                or (c.etapa or "").upper() in ("DESLIGADO", "CANCELADO"))
        if not saiu:
            # Só para quem VOLTOU de "Desligado" por outra porta (o quadro):
            # readmitir alguém que nunca saiu continua sendo engano, recusado.
            voltou = s.execute(text("""
                SELECT 1 FROM colaborador_etapas
                 WHERE colaborador_id = :c AND de = 'DESLIGADO'
                   AND criado_em::date >= :desde LIMIT 1"""),
                {"c": c.id, "desde": anterior.admissao}).first()
            if not voltou:
                raise ErroValidacao(
                    f"{c.nome} está ativo, com vínculo aberto desde "
                    f"{anterior.admissao:%d/%m/%Y} — não há o que readmitir. "
                    "Se a pessoa saiu de verdade, registre o desligamento antes.")
            return _readmissao_de_quem_ja_esta_ativo(s, c, anterior, admissao,
                                                     dados, usuario)
        fim = c.demissao or (admissao - timedelta(days=1))
        fim = max(fim, anterior.admissao)
        if fim >= admissao:
            raise ErroValidacao(
                f"A saída de {c.nome} está registrada em {fim:%d/%m/%Y}. A "
                "readmissão precisa ser depois disso.")
        anterior.demissao = fim
        anterior.motivo = anterior.motivo or (
            "fechado na readmissão: o cadastro já estava em Desligado")
        registrar_evento(s, "colaborador", c.id, "VINCULO_FECHADO_NA_READMISSAO",
                         {"vinculo_id": anterior.id, "demissao": str(fim),
                          "motivo": (f"o vínculo de {anterior.admissao:%d/%m/%Y} "
                                     f"estava aberto com o cadastro em Desligado; "
                                     f"fechado em {fim:%d/%m/%Y}"
                                     + ("" if c.demissao else
                                        " (sem data de saída no cadastro: "
                                        "véspera da readmissão)"))},
                         usuario.id if usuario else None)
        s.flush()
    if anterior is not None and admissao <= anterior.demissao:
        raise ErroValidacao(
            f"A saída anterior foi em {anterior.demissao:%d/%m/%Y}. A readmissão "
            "precisa ser depois disso.")

    vinculo = _da_lista(dados.get("vinculo"), VINCULOS, "vínculo") or c.vinculo or "CTPS"
    novo = ColaboradorVinculo(
        colaborador_id=c.id, vinculo=vinculo,
        tipo_contrato=_da_lista(dados.get("tipo_contrato"), TIPOS_CONTRATO,
                                "tipo de contrato") or c.tipo_contrato,
        empresa_id=int(dados["empresa_id"]) if dados.get("empresa_id") else c.empresa_id,
        cnpj_admissao=(str(dados.get("cnpj_admissao") or "").strip() or c.cnpj_admissao),
        cargo_id=int(dados["cargo_id"]) if dados.get("cargo_id") else c.cargo_id,
        convencao_id=(int(dados["convencao_id"]) if dados.get("convencao_id")
                      else c.convencao_id),
        obra_id=int(dados["obra_id"]) if dados.get("obra_id") else c.obra_id,
        salario=(None if (vinculo or "").upper() == "PRESTADOR"
                 else _dec(dados.get("salario"), "salário") or c.salario),
        matricula=(str(dados.get("matricula") or "").strip() or None),
        admissao=admissao, vinculo_anterior_id=anterior.id if anterior else None,
        usuario_id=usuario.id if usuario else None)
    # ⚑ READMISSÃO EM ATÉ UM ANO NÃO TEM EXPERIÊNCIA (20/11/2026). Ele: *"se
    # o colaborador sair e retornar num prazo de um ano, na readmissão o
    # contrato tem que ser indeterminado, ou seja, não entra em período de
    # experiência mais."* A lei (CLT art. 452) fala em 6 meses entre contratos
    # por prazo determinado; a regra da empresa é mais protetora (1 ano) e
    # está dentro da lei. Vale para quem volta de CARTEIRA a CARTEIRA.
    sem_experiencia = (
        (vinculo or "").upper() == "CTPS" and anterior is not None
        and (anterior.vinculo or "CTPS").upper() == "CTPS"
        and anterior.demissao is not None
        and (admissao - anterior.demissao).days <= DIAS_READMISSAO_SEM_EXPERIENCIA)
    if sem_experiencia:
        novo.tipo_contrato = "CLT_INDETERMINADO"
    s.add(novo)
    # O cadastro passa a refletir o vínculo de hoje.
    c.situacao, c.demissao = "ATIVO", None
    c.aviso_previo = c.ultimo_dia = None
    # A admissão (a da carteira) e o início (o dia em que pisou na obra) podem
    # ser diferentes — 25/11/2026, ver `pessoal_solicitacoes.TIPOS["CADASTRO"]`.
    c.admissao = admissao
    c.data_inicio = _data(dados.get("data_inicio"), "data de início") or admissao
    c.vinculo, c.tipo_contrato = novo.vinculo, novo.tipo_contrato
    c.cargo_id, c.convencao_id, c.obra_id = novo.cargo_id, novo.convencao_id, novo.obra_id
    c.empresa_id, c.cnpj_admissao = novo.empresa_id, novo.cnpj_admissao
    c.salario = novo.salario
    # ⚑ PRESTADOR NÃO TEM CONVENÇÃO NEM SALÁRIO (14/12/2026). O DP: *"o
    # salário deles são pagos por diária, ou então se a gente definir um
    # valor do mês."* O que vale para ele é a diária ou o valor do mês.
    if (novo.vinculo or "").upper() == "PRESTADOR":
        novo.convencao_id = c.convencao_id = None
        diaria = _dec(dados.get("valor_diaria"), "valor da diária")
        mes = _dec(dados.get("valor_mes"), "valor do mês")
        if diaria is not None:
            c.valor_diaria = diaria
        if mes is not None:
            c.valor_mes = mes
    if novo.matricula:
        c.matricula = novo.matricula
    if sem_experiencia:
        c.contrato_experiencia = SEM_EXPERIENCIA
        registrar_evento(s, "colaborador", c.id, "READMISSAO_SEM_EXPERIENCIA",
                         {"saida_anterior": str(anterior.demissao),
                          "readmissao": str(admissao),
                          "motivo": "voltou em até 1 ano: contrato por prazo "
                                    "indeterminado, sem experiência"},
                         usuario.id if usuario else None)
    s.flush()
    # ⚑ PARA ONDE A READMISSÃO VAI (19/11/2026). Ele: *"na hora que eu atender
    # essa readmissão de um prestador, aí a pessoa já vai para a etapa
    # concluído, porque aí nesse caso ele automaticamente já é ativado no
    # ponto e a questão do sistema de pagamento não é necessário."*
    #   · PRESTADOR → Concluído: não há registro a fazer em lugar nenhum;
    #   · CTPS      → Inicial: a carteira ainda tem de ser registrada pela
    #                 contabilidade, e é a fila do DP que leva até lá.
    # ⚠️ Antes ia para "EM_CONFERENCIA" — etapa que SAIU DE CIRCULAÇÃO em
    # 17/11/2026 (migração 107) e não tem coluna no quadro: quem era
    # readmitido sumia da fila do DP.
    de = (c.etapa or "").upper()
    destino = "CONCLUIDO" if (novo.vinculo or "").upper() == "PRESTADOR" \
        else "CADASTRO_INICIAL"
    c.etapa = destino
    s.add(ColaboradorEtapa(
        colaborador_id=c.id, de=de or None, para=destino,
        motivo=("readmissão de prestador: volta direto à ativa"
                if destino == "CONCLUIDO"
                else "readmissão em carteira: falta o registro da CTPS"),
        automatico=True, usuario_id=usuario.id if usuario else None))
    s.flush()
    registrar_evento(s, "colaborador", c.id, "READMITIDO",
                     {"admissao": str(admissao), "vinculo": novo.vinculo,
                      "vinculo_anterior_id": novo.vinculo_anterior_id},
                     usuario.id if usuario else None)
    return c


# ---------------------------------------------------------------------------
# ⚑ A READMISSÃO PEDIDA JÁ LIBERA O PONTO (27/11/2026). Ele: *"Como a pessoa
# está desligada, ela tem uma data de saída registrada (…) Isso aí está
# impactando na batida do ponto, mesmo que a pessoa tenha solicitado. (…) Essa
# data de saída ela tem que ficar no histórico, mas na hora que a pessoa
# solicitar a admissão, ela tem que sumir (…) E assim a pessoa já começa a
# poder bater ponto imediatamente."*
#
# É a mesma decisão de 25/11 para a admissão nova (o pré-cadastro bate ponto
# antes de o DP atender), agora para quem volta. O ponto lê do cadastro a
# situação e a data de saída (`ponto/core/cadastros._SITUACAO_DO_ERP`): com a
# saída vencida, a batida é recusada. Então, na hora do pedido:
#   · a passagem anterior fica guardada no VÍNCULO (a história: admissão e
#     saída) — se a pessoa não tinha vínculo gravado (cadastro importado), ele
#     é criado agora com as datas do cadastro, para a saída não se perder;
#   · o cadastro perde a saída, volta a ATIVO, com a admissão e o início do
#     pedido (provisórios: o DP confirma a admissão ao atender) e vai para a
#     etapa Inicial — a fila do DP;
#   · o que havia antes é devolvido para ser gravado no pedido: recusado ou
#     cancelado, `voltar_a_saida` põe tudo de volta.
# ---------------------------------------------------------------------------
def liberar_ponto_na_readmissao(s: Session, colaborador_id: int, inicio: Optional[date],
                                usuario: Optional[Usuario], *, motivo: str = "") -> dict[str, Any]:
    c = s.get(Colaborador, colaborador_id)
    if c is None:
        raise ErroValidacao("Colaborador não encontrado.")
    guardado = {
        "situacao": c.situacao, "etapa": c.etapa,
        "demissao": c.demissao.isoformat() if c.demissao else None,
        "ultimo_dia": c.ultimo_dia.isoformat() if c.ultimo_dia else None,
        "aviso_previo": c.aviso_previo.isoformat() if c.aviso_previo else None,
        "admissao": c.admissao.isoformat() if c.admissao else None,
        "data_inicio": c.data_inicio.isoformat() if c.data_inicio else None,
    }
    if c.demissao is not None:
        tem_historia = s.scalars(select(ColaboradorVinculo).where(
            ColaboradorVinculo.colaborador_id == c.id,
            ColaboradorVinculo.demissao.is_not(None))).first()
        aberto = vinculo_aberto(s, c.id)
        if aberto is not None:
            # Vínculo aberto numa pessoa com saída: fecha com a saída do cadastro.
            aberto.demissao = c.demissao
            aberto.ultimo_dia = aberto.ultimo_dia or c.ultimo_dia
            aberto.aviso_previo = aberto.aviso_previo or c.aviso_previo
        elif tem_historia is None:
            s.add(ColaboradorVinculo(
                colaborador_id=c.id, vinculo=c.vinculo or "CTPS",
                tipo_contrato=c.tipo_contrato, empresa_id=c.empresa_id,
                cnpj_admissao=c.cnpj_admissao, cargo_id=c.cargo_id,
                convencao_id=c.convencao_id, obra_id=c.obra_id, salario=c.salario,
                matricula=c.matricula,
                admissao=c.admissao or c.data_inicio or c.demissao,
                demissao=c.demissao, ultimo_dia=c.ultimo_dia,
                aviso_previo=c.aviso_previo,
                motivo="passagem anterior guardada ao pedir a readmissão",
                usuario_id=usuario.id if usuario else None))
    c.situacao = "ATIVO"
    c.demissao = c.ultimo_dia = c.aviso_previo = None
    if inicio is not None:
        c.data_inicio = inicio
        c.admissao = inicio
    de = (c.etapa or "").upper()
    if de != "CADASTRO_INICIAL":
        c.etapa = "CADASTRO_INICIAL"
        s.add(ColaboradorEtapa(
            colaborador_id=c.id, de=de or None, para="CADASTRO_INICIAL",
            motivo=(motivo or "readmissão pedida: liberada para bater ponto")[:300],
            automatico=True, usuario_id=usuario.id if usuario else None))
    s.flush()
    registrar_evento(s, "colaborador", c.id, "READMISSAO_PEDIDA_PONTO_LIBERADO",
                     {"saida_anterior": guardado["demissao"],
                      "inicio": inicio.isoformat() if inicio else None},
                     usuario.id if usuario else None)
    return guardado


def voltar_a_saida(s: Session, colaborador_id: int, guardado: dict[str, Any],
                   usuario: Optional[Usuario], *, motivo: str = "") -> None:
    """A readmissão não foi adiante (recusada ou cancelada): o cadastro volta a
    ser o do desligado, com a saída de antes — e o ponto volta a recusar."""
    c = s.get(Colaborador, colaborador_id)
    if c is None or not guardado:
        return
    d = lambda k: date.fromisoformat(guardado[k]) if guardado.get(k) else None  # noqa: E731
    c.situacao = guardado.get("situacao") or "DESLIGADO"
    c.demissao, c.ultimo_dia, c.aviso_previo = d("demissao"), d("ultimo_dia"), d("aviso_previo")
    c.admissao, c.data_inicio = d("admissao"), d("data_inicio")
    para = guardado.get("etapa") or "DESLIGADO"
    if (c.etapa or "") != para:
        s.add(ColaboradorEtapa(
            colaborador_id=c.id, de=c.etapa or None, para=para,
            motivo=(motivo or "readmissão não foi adiante: volta a saída anterior")[:300],
            automatico=True, usuario_id=usuario.id if usuario else None))
        c.etapa = para
    s.flush()
    registrar_evento(s, "colaborador", c.id, "READMISSAO_DESFEITA",
                     {"saida": guardado.get("demissao"), "motivo": motivo},
                     usuario.id if usuario else None)


def trocar_vinculo(s: Session, colaborador_id: int, dados: dict[str, Any],
                   usuario: Usuario) -> Colaborador:
    """Prestador que passa a ter carteira (ou o contrário).

    O dono: *"às vezes você tem um prestador de serviço (…) inicialmente admitiu
    ele como prestador, mas quer admitir na carteira (…) e tornar ele CTPS"*.

    É DOIS vínculos, não um campo trocado: o período de prestador tem de
    continuar legível, porque o INSS e a Justiça perguntam por ele. Fecha o
    vínculo atual no dia anterior e abre o novo — sem buraco e sem sobreposição.
    """
    c = s.get(Colaborador, colaborador_id)
    if c is None:
        raise ErroValidacao("Colaborador não encontrado.")
    destino = _da_lista(dados.get("vinculo"), VINCULOS, "vínculo")
    if not destino:
        raise ErroValidacao("Informe o vínculo novo (CTPS ou prestador).")
    inicio = _data(dados.get("admissao") or dados.get("inicio"), "início do vínculo novo")
    if inicio is None:
        raise ErroValidacao("Informe a partir de quando o vínculo novo vale.")
    atual = vinculo_aberto(s, c.id)
    if atual is None:
        # ⚑ 10/12/2026 — SDP-000105, "Assinar Carteira de Prestador": a
        # pessoa trabalhava como prestador, mas veio pela importação (Pipefy,
        # planilha) e o HISTÓRICO de vínculos nunca foi criado — só o cadastro
        # diz que ela está ativa. A troca recusava com "use a readmissão", e o
        # DP não tinha como entender: a pessoa não saiu. Mesma solução que
        # `continuar_como_prestador` já usa: o vínculo de hoje nasce aqui, a
        # partir do cadastro. Desligado de verdade continua indo à readmissão.
        if c.situacao in ("DESLIGADO", "CANCELADO") or (
                c.demissao is not None and ja_saiu(c.demissao)):
            raise ErroValidacao(
                f"{c.nome} está desligado"
                + (f" desde {c.demissao:%d/%m/%Y}" if c.demissao else "")
                + ". Para voltar com outro vínculo, use a readmissão.")
        atual = ColaboradorVinculo(
            colaborador_id=c.id, vinculo=c.vinculo or "PRESTADOR",
            tipo_contrato=c.tipo_contrato, empresa_id=c.empresa_id,
            cnpj_admissao=c.cnpj_admissao, cargo_id=c.cargo_id,
            convencao_id=c.convencao_id, obra_id=c.obra_id, salario=c.salario,
            matricula=c.matricula,
            admissao=(c.admissao or c.data_inicio
                      or inicio - timedelta(days=1)),
            motivo="vínculo de antes da importação, guardado na troca",
            usuario_id=usuario.id if usuario else None)
        s.add(atual)
        s.flush()
    if atual.vinculo == destino:
        raise ErroValidacao(
            f"{c.nome} já está como {VINCULO_ROTULOS.get(destino, destino)}.")
    if inicio <= atual.admissao:
        raise ErroValidacao(
            f"O vínculo atual começou em {atual.admissao:%d/%m/%Y}. O novo precisa "
            "começar depois disso.")
    atual.demissao = inicio - timedelta(days=1)
    # ⚑ "passou a TER VÍNCULO X" (17/11/2026): com o rótulo encurtado para
    # "CTPS", a frase antiga virava "passou a CTPS", que não se lê. A palavra é
    # a que ele pediu; a frase em volta é que se ajusta a ela.
    atual.motivo = f"passou a ter vínculo {VINCULO_ROTULOS.get(destino, destino)}"
    novo = ColaboradorVinculo(
        colaborador_id=c.id, vinculo=destino,
        tipo_contrato=_da_lista(dados.get("tipo_contrato"), TIPOS_CONTRATO,
                                "tipo de contrato"),
        empresa_id=int(dados["empresa_id"]) if dados.get("empresa_id") else atual.empresa_id,
        cnpj_admissao=(str(dados.get("cnpj_admissao") or "").strip() or atual.cnpj_admissao),
        cargo_id=int(dados["cargo_id"]) if dados.get("cargo_id") else atual.cargo_id,
        convencao_id=(int(dados["convencao_id"]) if dados.get("convencao_id")
                      else atual.convencao_id),
        obra_id=int(dados["obra_id"]) if dados.get("obra_id") else atual.obra_id,
        salario=_dec(dados.get("salario"), "salário") or atual.salario,
        matricula=(str(dados.get("matricula") or "").strip() or atual.matricula),
        admissao=inicio, vinculo_anterior_id=atual.id,
        usuario_id=usuario.id if usuario else None)
    s.add(novo)
    c.vinculo, c.tipo_contrato = destino, novo.tipo_contrato
    c.admissao = inicio
    if novo.salario:
        c.salario = novo.salario
    # ⚑ 04/12/2026: o vínculo novo levava empresa, cargo, convenção, obra e
    # matrícula só para o HISTÓRICO, e o cadastro da pessoa ficava com os de
    # antes (no prestador, quase sempre vazios). O pedido de Assinatura de CTPS
    # lê o cadastro — e recusava por "falta cargo, empresa de registro". A
    # operadora do DP: "assinar carteira de prestador não tá criando o pedido
    # à contabilidade". O que o vínculo novo diz passa a valer no cadastro.
    for campo in ("empresa_id", "cnpj_admissao", "cargo_id", "convencao_id",
                  "obra_id", "matricula"):
        valor = getattr(novo, campo, None)
        if valor not in (None, ""):
            setattr(c, campo, valor)
    s.flush()
    registrar_evento(s, "colaborador", c.id, "VINCULO_TROCADO",
                     {"de": atual.vinculo, "para": destino, "desde": str(inicio)},
                     usuario.id if usuario else None)
    return c


# ---------------------------------------------------------------------------
# ⚑ SAI DA CARTEIRA E CONTINUA COMO PRESTADOR (19/11/2026)
#
# Ele, sobre o "sim, continua" do pedido de desligamento:
#
#   *"Quando eu coloco sim, o colaborador vai continuar, o que é que acontece?
#    O ponto dele continua ativo, ele continua ativo. Mas o DP precisa validar
#    aquela informação. (…) Porque se o DP não confirmar (…) quem é que vai
#    saber se aquilo aconteceu ou não? E mais, o contrato de trabalho da pessoa
#    precisa mudar. Ele precisa mudar de CLT para prestador de serviço. A data
#    de saída dele vai ser apagada (…) As outras informações, elas têm que
#    estar registradas, mas no histórico."*
#
# E o porquê da confirmação, que vale mais que o resto: *"o cara pode dizer que
# não, ele vai continuar como prestador, mas de repente no meio do caminho
# decidiu-se que ele não continua mais."*
#
# ⚠️ ISTO SUBSTITUI A DECISÃO DE 15/11/2026 ("continua desligando e
# readmitindo — dois pedidos"). Aquela trava cobrava a readmissão esquecida;
# esta tira o esquecimento do caminho: a pessoa nunca chega a ser desligada,
# então o ponto não a recusa na manhã seguinte.
#
# São DUAS funções, porque são dois momentos:
#   1. `agendar_saida_da_carteira` — no atendimento do pedido. Grava as datas
#      da rescisão e NÃO desliga: a pessoa segue ativa e batendo ponto.
#   2. `passar_a_prestador` — quando o DP CONFIRMA, depois do último dia. Fecha
#      o vínculo de carteira no histórico e abre o de prestador; o cadastro
#      fica limpo para a "vida nova", nas palavras dele.
# Se a confirmação for "não continua", quem age é o `desligar` de sempre.
# ---------------------------------------------------------------------------
def agendar_saida_da_carteira(s: Session, colaborador_id: int,
                              dados: dict[str, Any],
                              usuario: Optional[Usuario]) -> Colaborador:
    """Grava a saída da carteira de quem CONTINUA trabalhando — sem desligar.

    ⚠️ A DATA DE SAÍDA NÃO VAI PARA O CADASTRO, e é isso que mantém a pessoa
    trabalhando: o ponto, a virada do dia e a folha olham `demissao`, e com ela
    preenchida a pessoa seria cortada no dia seguinte à saída — o mesmo defeito
    da readmissão esquecida, por outro caminho. A data mora no pedido de
    desligamento (que é de onde a contabilidade a lê) e vai para o vínculo de
    carteira quando o DP confirmar.
    """
    c = s.get(Colaborador, colaborador_id)
    if c is None:
        raise ErroValidacao("Colaborador não encontrado.")
    saida = _data(dados.get("data_saida") or dados.get("demissao"), "data de saída")
    if saida is None:
        raise ErroValidacao(
            "Informe a data de saída da carteira — é a data que vai para a "
            "rescisão, mesmo a pessoa continuando como prestador.")
    forma = _da_lista(dados.get("forma_desligamento"), FORMAS_DESLIGAMENTO,
                      "forma de desligamento")
    aviso = _data(dados.get("aviso_previo"), "aviso prévio")
    ultimo = _data(dados.get("ultimo_dia"), "último dia")
    # Último dia e aviso prévio vão para o cadastro: são informação da rescisão
    # e NÃO cortam nada (a régua é só `demissao`, ver `ja_saiu`).
    c.aviso_previo = aviso or c.aviso_previo
    c.ultimo_dia = ultimo or c.ultimo_dia
    v = vinculo_aberto(s, c.id)
    if v is not None:
        v.forma_desligamento = forma or v.forma_desligamento
        v.aviso_previo, v.ultimo_dia = c.aviso_previo, c.ultimo_dia
    s.flush()
    registrar_evento(s, "colaborador", c.id, "SAIDA_DA_CARTEIRA_AGENDADA",
                     {"data_saida": str(saida), "forma": forma,
                      "ultimo_dia": str(c.ultimo_dia) if c.ultimo_dia else None,
                      "continua_como_prestador": "a confirmar pelo DP"},
                     usuario.id if usuario else None)
    return c


def passar_a_prestador(s: Session, colaborador_id: int, dados: dict[str, Any],
                       usuario: Optional[Usuario]) -> Colaborador:
    """O DP confirmou: a pessoa saiu da carteira e segue como prestador.

    `dados`: `data_saida` (fim da carteira, a da rescisão), `inicio` (primeiro
    dia como prestador), `tipo_contrato` (do prestador) e, se houver,
    `valor_diaria` / `valor_mes`.

    ⚑ O QUE FICA NO HISTÓRICO, e não no cadastro: a data de saída, o aviso
    prévio, o último dia, a forma do desligamento e o salário da carteira —
    tudo no vínculo de carteira, que fecha aqui. E a trilha "Alterações no
    cadastro" ganha o de→para de cada campo que mudou.
    """
    c = s.get(Colaborador, colaborador_id)
    if c is None:
        raise ErroValidacao("Colaborador não encontrado.")
    if (c.vinculo or "CTPS").upper() != "CTPS":
        raise ErroValidacao(f"{c.nome} já não está como CTPS.")
    if ja_saiu(c.demissao):
        raise ErroValidacao(
            f"{c.nome} já está desligado. Para trazer de volta como prestador, "
            "use a readmissão.")
    saida = _data(dados.get("data_saida"), "data de saída da carteira")
    if saida is None:
        raise ErroValidacao("Falta a data de saída da carteira.")
    inicio = _data(dados.get("inicio") or dados.get("admissao"),
                   "início como prestador")
    if inicio is None:
        raise ErroValidacao("Informe o primeiro dia como prestador.")
    if inicio > date.today():
        raise ErroValidacao(
            f"O início como prestador ({inicio:%d/%m/%Y}) ainda não chegou. "
            "Confirme a partir desse dia — até lá a pessoa continua de carteira.")
    tipo = _da_lista(dados.get("tipo_contrato"), TIPOS_CONTRATO,
                     "tipo de contrato")
    if tipo not in TIPOS_CONTRATO_PRESTADOR:
        raise ErroValidacao(
            "Escolha o tipo de contrato do prestador ("
            + ", ".join(TIPO_CONTRATO_ROTULOS[t] for t in TIPOS_CONTRATO_PRESTADOR)
            + ").")

    antes = _retrato(c)
    v = vinculo_aberto(s, c.id)
    if v is None:
        # Quem veio pela importação pode não ter o vínculo registrado. Ele
        # nasce aqui, já fechado — senão a passagem de carteira sumiria do
        # histórico justamente de quem mais precisa dela.
        v = ColaboradorVinculo(
            colaborador_id=c.id, vinculo="CTPS", tipo_contrato=c.tipo_contrato,
            empresa_id=c.empresa_id, cnpj_admissao=c.cnpj_admissao,
            cargo_id=c.cargo_id, convencao_id=c.convencao_id, obra_id=c.obra_id,
            salario=c.salario, matricula=c.matricula,
            admissao=c.admissao or c.data_inicio or saida,
            usuario_id=usuario.id if usuario else None)
        s.add(v)
        s.flush()
    if inicio <= v.admissao:
        raise ErroValidacao(
            f"A carteira começou em {v.admissao:%d/%m/%Y}. O início como "
            "prestador precisa ser depois disso.")
    if saida < v.admissao:
        raise ErroValidacao("A saída da carteira é antes da admissão.")
    v.demissao = saida
    v.aviso_previo = c.aviso_previo or v.aviso_previo
    v.ultimo_dia = c.ultimo_dia or v.ultimo_dia
    v.forma_desligamento = (_da_lista(dados.get("forma_desligamento"),
                                      FORMAS_DESLIGAMENTO, "forma de desligamento")
                            or v.forma_desligamento)
    v.motivo = "saiu da carteira e continuou como prestador de serviço"
    novo = ColaboradorVinculo(
        colaborador_id=c.id, vinculo="PRESTADOR", tipo_contrato=tipo,
        empresa_id=v.empresa_id, cnpj_admissao=v.cnpj_admissao,
        cargo_id=v.cargo_id, convencao_id=v.convencao_id, obra_id=v.obra_id,
        salario=None, matricula=v.matricula, admissao=inicio,
        vinculo_anterior_id=v.id, usuario_id=usuario.id if usuario else None)
    s.add(novo)

    # A VIDA NOVA: o cadastro passa a dizer o que vale HOJE.
    c.vinculo, c.tipo_contrato = "PRESTADOR", tipo
    c.admissao = c.data_inicio = inicio
    c.demissao = c.aviso_previo = c.ultimo_dia = None
    c.situacao = "ATIVO"
    # Salário e contrato de experiência são da carteira (`CAMPOS_SO_SE`): ficam
    # no vínculo que fechou, e saem do cadastro para não aparecerem como se
    # valessem para o prestador.
    c.salario = None
    c.contrato_experiencia = None
    diaria = _dec(dados.get("valor_diaria"), "valor da diária")
    mes = _dec(dados.get("valor_mes"), "valor do mês")
    if diaria is not None:
        c.valor_diaria = diaria
    if mes is not None:
        c.valor_mes = mes
    s.flush()
    mudou = _diferenca(antes, _retrato(c))
    if mudou:
        registrar_evento(s, "colaborador", c.id, "ALTERADO",
                         {"nome": c.nome, "cpf": c.cpf, "mudou": mudou,
                          "por": "saída da carteira, continua como prestador"},
                         usuario.id if usuario else None)
    registrar_evento(s, "colaborador", c.id, "VINCULO_TROCADO",
                     {"de": "CTPS", "para": "PRESTADOR",
                      "desde": str(inicio), "saida_da_carteira": str(saida),
                      "tipo_contrato": tipo},
                     usuario.id if usuario else None)
    return c


# ---------------------------------------------------------------------------
# Alteração de salário, cargo e obra — com motivo
# ---------------------------------------------------------------------------
def registrar_alteracao(s: Session, colaborador_id: int, dados: dict[str, Any],
                        usuario: Usuario) -> ColaboradorAlteracao:
    """Grava a mudança E o estado novo, na mesma transação.

    O dono: *"tem a questão salarial e as alterações salariais pra serem
    gravadas"*. No Pipefy o pedido de alteração de cargo existia (com cargo
    pleiteado, deferido, salário e justificativa) mas o resultado não ficava em
    lugar nenhum: o card fechava e o campo do cadastro era sobrescrito.
    """
    c = s.get(Colaborador, colaborador_id)
    if c is None:
        raise ErroValidacao("Colaborador não encontrado.")
    vigencia = _data(dados.get("vigencia"), "vigência") or date.today()
    salario_novo = _dec(dados.get("salario"), "salário")
    cargo_novo = int(dados["cargo_id"]) if dados.get("cargo_id") else None
    conv_nova = int(dados["convencao_id"]) if dados.get("convencao_id") else None
    obra_nova = int(dados["obra_id"]) if dados.get("obra_id") else None
    if not any((salario_novo, cargo_novo, conv_nova, obra_nova)):
        raise ErroValidacao("Informe o que está mudando: salário, cargo, convenção ou obra.")
    mudou_cargo = cargo_novo is not None and cargo_novo != c.cargo_id
    mudou_salario = salario_novo is not None and salario_novo != c.salario
    tipo = ("CARGO_E_SALARIO" if mudou_cargo and mudou_salario
            else "CARGO" if mudou_cargo
            else "SALARIO" if mudou_salario
            else "OBRA" if obra_nova and obra_nova != c.obra_id
            else "CONVENCAO")
    a = ColaboradorAlteracao(
        colaborador_id=c.id, vinculo_id=(vinculo_aberto(s, c.id) or ColaboradorVinculo()).id,
        tipo=tipo, vigencia=vigencia,
        cargo_de_id=c.cargo_id, cargo_para_id=cargo_novo or c.cargo_id,
        convencao_de_id=c.convencao_id, convencao_para_id=conv_nova or c.convencao_id,
        obra_de_id=c.obra_id, obra_para_id=obra_nova or c.obra_id,
        salario_de=c.salario, salario_para=salario_novo or c.salario,
        motivo=_da_lista(dados.get("motivo"), MOTIVOS_ALTERACAO, "motivo"),
        justificativa=(str(dados.get("justificativa") or "").strip() or None),
        usuario_id=usuario.id if usuario else None)
    s.add(a)
    if cargo_novo:
        c.cargo_id = cargo_novo
    if conv_nova:
        c.convencao_id = conv_nova
    if obra_nova:
        c.obra_id = obra_nova
    if salario_novo:
        c.salario = salario_novo
    v = vinculo_aberto(s, c.id)
    if v is not None:
        v.cargo_id, v.convencao_id, v.obra_id = c.cargo_id, c.convencao_id, c.obra_id
        v.salario = c.salario
    s.flush()
    registrar_evento(s, "colaborador", c.id, "ALTERACAO_REGISTRADA",
                     {"tipo": tipo, "vigencia": str(vigencia),
                      "salario_de": str(a.salario_de or ""),
                      "salario_para": str(a.salario_para or ""),
                      "motivo": a.motivo}, usuario.id if usuario else None)
    return a


# ---------------------------------------------------------------------------
# Ler a ficha
# ---------------------------------------------------------------------------
# Quantas alterações a ficha mostra. Teto porque um cadastro muito mexido
# traria centenas de linhas para uma aba — e quem procura "quando mudou o
# nome" quer as últimas, não todas.
TETO_DE_ALTERACOES = 200


ROTULO_DO_EVENTO = {
    "DESLIGADO": "Desligado",
    "ETAPA_MUDOU": "Etapa mudou",
    "READMITIDO": "Readmitido",
    "READMISSAO_SEM_EXPERIENCIA": "Readmitido sem experiência",
    "READMISSAO_DESFEITA": "Readmissão desfeita",
    "READMISSAO_PEDIDA_PONTO_LIBERADO": "Readmissão pedida (ponto liberado)",
    "READMISSAO_SEM_NOVO_VINCULO": "Readmissão sem vínculo novo",
    "VINCULO_FECHADO_NA_READMISSAO": "Vínculo antigo fechado",
    "VINCULO_TROCADO": "Vínculo trocado",
    "SAIDA_DA_CARTEIRA_AGENDADA": "Saída da carteira agendada",
    "DESLIGAMENTO_CANCELADO": "Desligamento cancelado",
    "ALTERACAO_REGISTRADA": "Alteração de salário/cargo",
    "AFASTAMENTO_ABERTO": "Afastado",
    "AFASTAMENTO_ENCERRADO": "Voltou do afastamento",
    "AFASTAMENTO_TIPO_CORRIGIDO": "Tipo do afastamento corrigido",
    "TRANSFERENCIA_DE_OBRA": "Transferência de obra",
    "OBRA_DO_MES": "Obra do mês",
    "SOLICITACAO_DP_ABERTA": "Pedido ao DP aberto",
    "ACESSO_VINCULADO": "Acesso ao sistema ligado",
    "ACESSO_DESVINCULADO": "Acesso ao sistema desligado",
    "ACESSO_BLOQUEADO": "Acesso bloqueado",
    "DEPENDENTE_SALVO": "Dependente salvo",
    "DEPENDENTE_EXCLUIDO": "Dependente excluído",
    "TERMO_PARA_ASSINAR": "Termo para assinar",
    "TERMO_ASSINADO": "Termo assinado",
    "VIROU_INDETERMINADO": "Contrato virou indeterminado",
    "FERIAS_QUITADAS_ATE": "Férias quitadas",
    "SEGURO_OBRA_DEFINIDA": "Obra do seguro",
    "MARCACOES_DO_PONTO": "Batidas do ponto",
    "ID_FORTES_PELO_AGENTE": "Código do Fortes",
    "DEVOLUCAO_PEDIDA": "Devolução pedida à obra",
    "CADASTRO_REMOVIDO": "Cadastro removido",
    "PONTO_CONFIGURADO": "Ponto configurado (vigia)",
}


def descrever_evento(acao: str, d: dict[str, Any]) -> str:
    """Uma linha em português sobre o que o evento registrou."""
    def data(v: Any) -> str:
        try:
            return date.fromisoformat(str(v)[:10]).strftime("%d/%m/%Y")
        except (TypeError, ValueError):
            return str(v or "")
    if acao == "ETAPA_MUDOU":
        de = ETAPA_ROTULOS.get(str(d.get("de") or ""), d.get("de") or "—")
        para = ETAPA_ROTULOS.get(str(d.get("para") or ""), d.get("para") or "—")
        return (f"{de} → {para}" + (f" — {d['motivo']}" if d.get("motivo") else "")
                + (" (automático)" if d.get("automatico") else ""))
    if acao == "DESLIGADO":
        partes = [str(d.get("por") or d.get("motivo") or "").strip()]
        if d.get("data_saida"):
            partes.append(f"saída em {data(d['data_saida'])}")
        if d.get("batidas"):
            partes.append(f"{d['batidas']} batida(s) de ponto")
        return " — ".join(x for x in partes if x) or "desligado"
    if acao in ("READMITIDO", "READMISSAO_SEM_NOVO_VINCULO",
                "VINCULO_FECHADO_NA_READMISSAO"):
        return str(d.get("motivo") or "") or (
            f"admissão em {data(d.get('admissao'))}" if d.get("admissao") else "")
    if acao == "VINCULO_TROCADO":
        return f"{d.get('de', '')} → {d.get('para', '')}" + (
            f" desde {data(d['desde'])}" if d.get("desde") else "")
    if acao == "ALTERACAO_REGISTRADA":
        return (f"{d.get('tipo', '')}: {d.get('salario_de') or '—'} → "
                f"{d.get('salario_para') or '—'}, vigência {data(d.get('vigencia'))}")
    if acao in ("AFASTAMENTO_ABERTO", "AFASTAMENTO_ENCERRADO"):
        return " · ".join(x for x in (
            str(d.get("tipo") or ""),
            f"início {data(d['inicio'])}" if d.get("inicio") else "",
            f"volta {data(d['retorno'])}" if d.get("retorno") else "") if x)
    for chave in ("motivo", "por", "o_que", "descricao"):
        if d.get(chave):
            return str(d[chave])
    return ""


def alteracoes_do_cadastro(s: Session, colaborador_id: int) -> list[dict[str, Any]]:
    """Quem mudou o quê, quando, de que valor para qual.

    Sai da trilha de eventos (`eventos`), que é onde `salvar` grava. Mostra uma
    LINHA POR CAMPO: uma gravação que mudou três campos aparece como três
    linhas, porque a pergunta que isto responde é sempre sobre UM campo
    ("quando mudou o nome?"), não sobre a gravação.
    """
    # ⚑ TODA A TRILHA, E NÃO SÓ O CAMPO A CAMPO (14/12/2026). O DP, sobre um
    # prestador achado em "Desligado": *"ninguém sabe como é que ele foi parar
    # em desligado, tampouco tem o histórico dessa alteração dentro do
    # cadastro dele."* O sistema GRAVAVA — mudança de etapa, desligamento pela
    # data, readmissão, troca de vínculo, afastamento —, mas esta lista só
    # mostrava três tipos de evento. O resto existia e ninguém via.
    linhas = s.execute(text("""
        SELECT e.criado_em, e.acao, e.detalhe, u.nome AS quem
          FROM eventos e
          LEFT JOIN usuarios u ON u.id = e.usuario_id
         WHERE e.entidade_tipo = 'colaborador' AND e.entidade_id = :c
         ORDER BY e.criado_em DESC, e.id DESC
         LIMIT :teto"""), {"c": colaborador_id, "teto": TETO_DE_ALTERACOES}
    ).mappings().all()

    saida: list[dict[str, Any]] = []
    for l in linhas:
        detalhe = l["detalhe"] or {}
        quando = l["criado_em"].isoformat() if l["criado_em"] else ""
        quem = l["quem"] or "o sistema"
        if l["acao"] == "CRIADO":
            saida.append({"quando": quando, "quem": quem, "rotulo": "Cadastro criado",
                          "campo": "", "de": "", "para": "", "criacao": True})
            continue
        if l["acao"] not in ("ALTERADO", "PREENCHIDO_POR_DOCUMENTO"):
            saida.append({"quando": quando, "quem": quem, "evento": True,
                          "rotulo": ROTULO_DO_EVENTO.get(
                              l["acao"], l["acao"].replace("_", " ").capitalize()),
                          "campo": "", "de": "", "para": "",
                          "descricao": descrever_evento(l["acao"], detalhe)})
            continue
        if l["acao"] == "PREENCHIDO_POR_DOCUMENTO" and not detalhe.get("mudou"):
            saida.append({"quando": quando, "quem": quem, "evento": True,
                          "rotulo": "Preenchido por documento", "campo": "",
                          "de": "", "para": "", "por_documento": True,
                          "descricao": "; ".join(map(str, detalhe.get("mudancas") or []))})
            continue
        mudou = detalhe.get("mudou") or []
        if not mudou:
            # ⚠️ As gravações ANTERIORES a 18/11/2026 não têm o campo a campo —
            # o que se guardava era um retrato de três colunas. Dizer isso é
            # melhor que mostrar linha vazia: quem procura entende por que não
            # acha, em vez de achar que o sistema perdeu.
            saida.append({
                "quando": quando, "quem": quem,
                "rotulo": "Cadastro alterado",
                "campo": "", "de": "", "para": "",
                "sem_detalhe": "alteração registrada antes de 18/11/2026, quando "
                               "o sistema ainda não guardava campo por campo"})
            continue
        for m in mudou:
            saida.append({
                "quando": quando, "quem": quem,
                "campo": m.get("campo", ""),
                "rotulo": m.get("rotulo") or rotulo_do_campo(m.get("campo", "")),
                "de": m.get("de", ""), "para": m.get("para", ""),
                "por_documento": l["acao"] == "PREENCHIDO_POR_DOCUMENTO",
            })
    return saida


def ficha(s: Session, colaborador_id: int) -> dict[str, Any]:
    c = s.get(Colaborador, colaborador_id)
    if c is None:
        raise ErroValidacao("Colaborador não encontrado.")
    cargos = {x.id: x.nome for x in s.scalars(select(Cargo)).all()}
    convs = {x.id: x.nome for x in s.scalars(select(Convencao)).all()}
    campos = [col.name for col in Colaborador.__table__.columns]
    dados: dict[str, Any] = {}
    for campo in campos:
        v = getattr(c, campo)
        dados[campo] = (v.isoformat() if hasattr(v, "isoformat")
                        else float(v) if isinstance(v, Decimal) else v)
    dados["cargo"] = cargos.get(c.cargo_id or 0, "")
    dados["convencao"] = convs.get(c.convencao_id or 0, "")
    # 10/12/2026: "Seguro de vida?" (migração 144) — fora do ORM, ver `tem_seguro_vida`.
    dados["seguro_vida"] = tem_seguro_vida(s, c.id)
    dados["dependentes"] = [{
        "id": d.id, "nome": d.nome, "parentesco": d.parentesco,
        "parentesco_rotulo": PARENTESCO_ROTULOS.get(d.parentesco, d.parentesco),
        "data_nascimento": d.data_nascimento.isoformat() if d.data_nascimento else None,
        "cpf": d.cpf or "", "salario_familia": d.salario_familia,
        "dependente_ir": d.dependente_ir, "observacoes": d.observacoes or "",
    } for d in s.scalars(select(ColaboradorDependente).where(
        ColaboradorDependente.colaborador_id == c.id).order_by(
        ColaboradorDependente.data_nascimento)).all()]
    dados["vinculos"] = [{
        "id": v.id, "vinculo": v.vinculo,
        "vinculo_rotulo": VINCULO_ROTULOS.get(v.vinculo, v.vinculo),
        "tipo_contrato": v.tipo_contrato or "",
        "tipo_contrato_rotulo": TIPO_CONTRATO_ROTULOS.get(v.tipo_contrato or "", ""),
        "cargo": cargos.get(v.cargo_id or 0, ""), "convencao": convs.get(v.convencao_id or 0, ""),
        "salario": float(v.salario) if v.salario else None,
        "matricula": v.matricula or "",
        "admissao": v.admissao.isoformat(),
        "demissao": v.demissao.isoformat() if v.demissao else None,
        "aberto": v.demissao is None,
        "forma_desligamento": v.forma_desligamento or "",
        "forma_rotulo": FORMA_DESLIGAMENTO_ROTULOS.get(v.forma_desligamento or "", ""),
        "motivo": v.motivo or "", "readmissao": v.vinculo_anterior_id is not None,
    } for v in s.scalars(select(ColaboradorVinculo).where(
        ColaboradorVinculo.colaborador_id == c.id).order_by(
        ColaboradorVinculo.admissao.desc())).all()]
    dados["alteracoes"] = [{
        "id": a.id, "tipo": a.tipo, "vigencia": a.vigencia.isoformat(),
        "cargo_de": cargos.get(a.cargo_de_id or 0, ""),
        "cargo_para": cargos.get(a.cargo_para_id or 0, ""),
        "salario_de": float(a.salario_de) if a.salario_de else None,
        "salario_para": float(a.salario_para) if a.salario_para else None,
        "motivo": a.motivo or "",
        "motivo_rotulo": MOTIVO_ALTERACAO_ROTULOS.get(a.motivo or "", ""),
        "justificativa": a.justificativa or "",
    } for a in s.scalars(select(ColaboradorAlteracao).where(
        ColaboradorAlteracao.colaborador_id == c.id).order_by(
        ColaboradorAlteracao.vigencia.desc())).all()]
    # ⚑ A TRILHA DE ALTERAÇÕES DO CADASTRO (18/11/2026). Ele: *"tudo PRECISA
    # estar registrado no histórico (…) quem e quando e o valor de antes e o
    # atual."* Registrar sem mostrar não serve — ver `salvar`.
    dados["mudancas"] = alteracoes_do_cadastro(s, c.id)
    # O QUE FALTA PARA ADMITIR: a lista que o DP persegue, calculada aqui para a
    # tela e a Agenda dizerem a mesma coisa.
    dados["falta"] = o_que_falta(c)
    # OS PAPÉIS, separados dos campos: campo em branco é digitação que falta;
    # papel em branco é documento que ninguém pediu à pessoa. São duas conversas
    # diferentes, e misturá-las faria a ficha dizer "falta CTPS" tanto para o
    # número quanto para a imagem dela.
    dados["falta_documento"] = documentos_que_faltam(s, c.id, c.vinculo)
    # O ACESSO AO ERP desta pessoa (migração 096). `usuario_id` já veio junto
    # com as colunas; o que a tela precisa a mais é o ENDEREÇO com que ela
    # entra e se o acesso está de pé — "tem login" e "o login funciona" são
    # perguntas diferentes, e a segunda é a que importa depois de um
    # desligamento.
    # A FOTO vem do ponto (10/11/2026). Aqui só o "tem ou não tem": a imagem
    # vai pela rota dela, para a ficha não carregar meio megabyte toda vez.
    dados["tem_foto"] = tem_foto_do_ponto(s, c.id)
    if getattr(c, "usuario_id", None):
        operador = s.get(Usuario, c.usuario_id)
        dados["usuario_email"] = operador.email if operador else ""
        dados["usuario_ativo"] = bool(operador.ativo) if operador else False
    else:
        dados["usuario_email"] = ""
        dados["usuario_ativo"] = False
    # ⚑ A OBRA ATUAL, PELO PONTO (20/11/2026, migração 118): ao lado da obra
    # de cadastro, para o DP ver a transferência que ninguém registrou.
    from app.apps.erp.core import obra_atual
    atual = obra_atual.da_pessoa(s, colaborador_id)
    dados["obra_atual"] = ({"codigo": atual.get("codigo") or "",
                            "nome": atual.get("nome") or "",
                            "obra_id": atual.get("obra_id"),
                            "desde": atual["desde"].isoformat() if atual.get("desde") else None}
                           if atual else None)
    return dados


# ===========================================================================
# ⚑ O QUE FALTA PARA ADMITIR — A TABELA, decidida por ele em 18/11/2026
#
# Era uma lista única de 15 campos com UMA exceção escrita à mão ("prestador
# não precisa de PIS nem de CTPS"). Virou tabela porque ele revisou a medição
# dos 660 cadastros (`ERP › Pessoal › Regras do cadastro`) e decidiu regra por
# regra — e lista única não tem onde guardar "este campo é só de quem é PJ".
#
# ⚠️ "OBRIGATÓRIO" AQUI NÃO BLOQUEIA GRAVAR, e isso é decisão antiga que
# continua valendo: o cadastro chega pela metade e vai sendo completado. O que
# esta tabela faz é dizer, em letras, **o que falta para a pessoa ser admitida
# de verdade** — e é essa lista que a ficha mostra e que a trava de concluir
# usa. Travar a gravação faria o DP preencher campo com "0" para a tela
# deixar salvar, que é exatamente o que o Pipefy causava.
#
# A FONTE DE CADA LINHA: ou já valia antes, ou foi medida nos cadastros e
# confirmada por ele. Onde a medição não alcançou, está dito.
# ===========================================================================
OBRIGATORIOS_SEMPRE = (
    ("data_nascimento", "data de nascimento"), ("nome_mae", "nome da mãe"),
    ("rg", "nº da identidade"), ("rg_orgao", "órgão emissor"),
    ("logradouro", "endereço"), ("municipio", "município"), ("uf", "UF"),
    ("cep", "CEP"), ("telefone", "telefone"), ("cargo_id", "cargo"),
    ("obra_id", "obra"),
    # ⚑ Adotados em 18/11/2026 — medidos em "quase todos os cadastros, com
    # vínculo ou sem", e por isso NÃO são condicionais.
    ("data_inicio", "data de início"),
    ("empresa_id", "empresa de registro"),
    # Já valia para todos antes da medição, e nada mandou mudar.
    ("admissao", "data de admissão"),
)

OBRIGATORIOS_POR_VINCULO = {
    # ⚑ Medidos e confirmados por ele em 18/11/2026, nos 413 CTPS:
    #   PIS e CTPS já valiam; a SÉRIE da CTPS (98,8%), o CONTRATO DE
    #   EXPERIÊNCIA (98,3%) e a CONVENÇÃO (97,6%) entraram agora.
    #   O SALÁRIO saiu do "sempre" e passou a ser só daqui: nos 222
    #   prestadores ele está vazio em 97,3%, e quem é prestador recebe por
    #   diária ou por mês, não por salário.
    # ⚑ O PIS SAIU EM 19/11/2026. Ele: *"não tornar item obrigatório, porque o
    # cadastro social é feito com o CPF."* O campo continua no cadastro.
    "CTPS": (
        ("ctps_numero", "nº da CTPS"),
        ("ctps_serie", "série da CTPS"),
        ("contrato_experiencia", "contrato de experiência"),
        ("convencao_id", "convenção"),
        ("salario", "salário"),
    ),
    # ⚑ A CONVENÇÃO SAIU DO PRESTADOR EM 20/11/2026. Ela tinha entrado por
    # suposição minha (207 de 207 autônomos com o campo preenchido), e ele
    # corrigiu: *"Autônomo não tem convenção. Apenas se define o valor da
    # diária."* O campo preenchido era sobra do Pipefy, não regra.
    "PRESTADOR": (),
}

OBRIGATORIOS_POR_CONTRATO = {
    # ⚑ Decisão dele, com todas as letras, em 18/11/2026: *"os campos abaixo
    # são apenas para o Contrato PJ: CNPJ (PJ), Razão social (PJ)"*. A medição
    # só viu 10 PJ em 660 cadastros — abaixo do mínimo —, então quem respondeu
    # foi ele, não o número.
    "PJ": (
        ("razao_social_pj", "razão social (PJ)"),
        ("cnpj_pj", "CNPJ (PJ)"),
    ),
    # ⚑ 20/11/2026, ele: *"Autônomo (…) apenas se define o valor da diária."*
    "AUTONOMO_RPA": (
        ("valor_diaria", "valor da diária"),
    ),
}

# ===========================================================================
# ⚑ CAMPO QUE SÓ APARECE EM ALGUNS CASOS — adotado da medição em 18/11/2026
#
# Ele perguntou o que fez esta declaração existir:
#
#   *"Quando eu coloco medir de novo, as regras anteriormente definidas não
#    deveriam sumir?"*
#
# Deveriam, e não sumiam — **por culpa de um desenho meu**. Eu havia adotado as
# regras de "obrigatório" numa tabela aqui e as de "não exibir" escrevendo à mão
# dentro da tela, e a comparação da medição olhava só o formulário do PORTAL.
# Três lugares guardando a mesma decisão, e a tela de regras continuava
# oferecendo o que já estava feito.
#
# Agora há UMA declaração por tipo de regra, e TRÊS leitores:
#   · `o_que_falta` (os obrigatórios) e o formulário (os ocultos);
#   · a tela do cadastro, que esconde o campo;
#   · `regras_pelos_dados.comparar_com_o_formulario`, que tira da lista dele o
#     que já está implementado.
#
# ⚠️ CAMPO OCULTO NÃO É CAMPO REMOVIDO: ele continua no documento, só não
# aparece. A gravação manda só o que está na tela, e remover deixaria o valor
# antigo intacto no banco quando a pessoa mudasse de vínculo.
# ===========================================================================
CAMPOS_SO_SE: dict[str, dict[str, tuple[str, ...]]] = {
    # Decisão dele, com todas as letras: *"os campos abaixo são apenas para o
    # Contrato PJ: CNPJ (PJ), Razão social (PJ)"*. A medição viu 10 PJ em 660 —
    # abaixo do mínimo —, então quem respondeu foi ele.
    "razao_social_pj": {"tipo_contrato": ("PJ",)},
    "cnpj_pj": {"tipo_contrato": ("PJ",)},
    # Medidos e adotados: nos 222 prestadores o salário está vazio em 97,3% e o
    # contrato de experiência em 97,7%. Prestador recebe por diária ou por mês,
    # e não tem período de experiência.
    "salario": {"vinculo": ("CTPS",)},
    "contrato_experiencia": {"vinculo": ("CTPS",)},
    # ⚑ 20/11/2026: convenção coletiva é de quem tem carteira. Ele:
    # *"Autônomo não tem convenção."*
    "convencao_id": {"vinculo": ("CTPS",)},
}


def campo_aparece(campo: str, *, vinculo: Any = "", tipo_contrato: Any = "") -> bool:
    """Este campo faz sentido para esta pessoa?

    ⚠️ O TIPO DE CONTRATO IMPLICA O VÍNCULO (`vinculo_pelo_contrato`), e sem
    isso uma regra escrita em vínculo não alcançaria a pergunta feita em
    contrato — "salário aparece para autônomo RPA?" tem de responder não, mesmo
    a regra dizendo apenas "salário é de quem tem CTPS".
    """
    regra = CAMPOS_SO_SE.get(campo)
    if not regra:
        return True
    v = str(vinculo or "").strip().upper() or vinculo_pelo_contrato(tipo_contrato)
    ct = str(tipo_contrato or "").strip().upper()
    atual = {"vinculo": v, "tipo_contrato": ct}
    for chave, permitidos in regra.items():
        valor = atual.get(chave, "")
        # Enquanto ninguém respondeu a chave, o campo fica ESCONDIDO: era o
        # defeito do "PJ" aparecendo antes de alguém dizer o vínculo.
        if valor not in permitidos:
            return False
    return True


# O que NÃO se cobra, e por quê. Separado dos obrigatórios de propósito: a
# ausência de uma linha aqui seria "esqueci", e uma linha é "decidi".
NAO_SE_COBRA = {
    # PJ não tem convenção coletiva, e os 10 PJ do cadastro não deram base
    # para medir. Se estiver errado, é tirar esta linha.
    ("PJ", "convencao_id"): "PJ não entra em convenção coletiva",
}

# Mantido só para não quebrar quem importa o nome antigo. Não use em código
# novo: a tabela acima é a resposta.
CAMPOS_OBRIGATORIOS_CTPS = tuple(
    OBRIGATORIOS_SEMPRE + OBRIGATORIOS_POR_VINCULO["CTPS"])


# OS SEIS PAPÉIS QUE O PIPE EXIGIA PARA ADMITIR, com o tipo do catálogo do
# Arquivo. Os quatro primeiros são de todo mundo; CTPS só de quem é CTPS.
#
# Por que isto existe: no Pipefy, o anexo era campo obrigatório do formulário —
# e os papéis iam para uma pasta do Dropbox por pessoa. No ERP eles vão para o
# Google Drive, pelo Arquivo, e a obrigatoriedade virou ESTA LISTA: o cadastro
# salva sem os papéis (senão ninguém consegue começar), mas a ficha diz, em
# letras, o que falta para a pessoa ser admitida de verdade.
# ⚑ TRÊS SAÍRAM DA LISTA EM 10/11/2026, e cada uma por um motivo dele:
#
#   · **ASO** — *"esse seria o correto, mas não. Não vamos colocar ele como
#     obrigatório ainda."* Fica no catálogo e continua sendo arquivado; o que
#     ele não faz mais é travar a admissão.
#   · **Carteira de trabalho** — *"carteira de trabalho para quem não é
#     prestador não fica mais obrigatório."*
#   · **Foto do colaborador** — ela não é mais PEDIDA a ninguém: *"a foto vai
#     ser alimentada pelo ponto (…) a primeira foto do ponto que ele começar a
#     usar, ele coloca como cadastro, que isso aí facilita."* Cobrar um papel
#     que o sistema busca sozinho é cobrar trabalho que não existe.
#
# ⚑ O QUE ISSO NÃO QUER DIZER: que o papel não serve. Os três continuam no
# catálogo do Arquivo e aparecem na ficha; o que mudou é que a ficha não diz
# mais "falta isto para admitir" por causa deles. Obrigatoriedade que a empresa
# não pratica vira aviso que todo mundo aprende a ignorar — e aí o aviso de
# verdade some junto.
DOCUMENTOS_DA_ADMISSAO = (
    ("DOC-IDENTIDADE", "documento de identificação (RG, CNH ou CPF)", False),
    ("COMPROVANTE-ENDERECO-PESSOA", "comprovante de endereço", False),
)


def documentos_que_faltam(s: Session, colaborador_id: int,
                          vinculo: Optional[str] = None) -> list[str]:
    """Quais dos papéis da admissão esta pessoa ainda não tem no Arquivo.

    Documento excluído some da lista de verdade (o Arquivo apaga o registro,
    não desativa), então ele volta a ser cobrado — que é o certo: se o papel foi
    excluído por estar errado, ele tem de ser pedido de novo.
    """
    from app.apps.erp.db.models.financeiro import Documento
    tem = {d.tipo_codigo for d in s.scalars(select(Documento).where(
        Documento.colaborador_id == colaborador_id)).all()}
    so_ctps = (vinculo or "CTPS").upper() != "PRESTADOR"
    return [rotulo for codigo, rotulo, exige_ctps in DOCUMENTOS_DA_ADMISSAO
            if codigo not in tem and (so_ctps or not exige_ctps)]


# ---------------------------------------------------------------------------
# A FOTO VEM DO PONTO — e ninguém anexa nada (10/11/2026)
#
# Ele: *"foto do colaborador, eu gostaria de deixar, como eu disse, a partir do
# ponto mesmo. (…) a primeira foto do ponto que ele começar a usar, ele coloca
# como cadastro, que isso aí facilita. A gente já vai ter uma imagem no
# documento que foi encaminhado."*
#
# ⚑ DUAS FONTES, NESTA ORDEM, e a ordem é a regra:
#
#   1. a foto que alguém ESCOLHEU como cadastral no ponto
#      (`ponto.colaborador_config.foto_cadastral_id`);
#   2. não havendo escolha, **a PRIMEIRA foto que a pessoa bateu** — que é
#      exatamente o que ele descreveu.
#
# Escolha de gente vence o automático: quem foi até a tela do ponto e marcou
# uma foto melhor fez isso por um motivo, e o automático não pode desfazer.
#
# ⚑ SÓ LEITURA, E PROTEGIDA. O schema do ponto nasce das migrações DELE, que
# são de outra área: num banco onde o ponto nunca rodou, estas consultas
# falham — e em Postgres uma consulta que falha ABORTA A TRANSAÇÃO INTEIRA,
# mesmo pega por `except`. Por isso o savepoint, igual ao do diário de obra.
# E por isso o ERP não GRAVA nada no ponto: fixar a escolha lá é mudança na
# área do ponto, não daqui.
# ---------------------------------------------------------------------------
def foto_do_ponto(s: Session, colaborador_id: int) -> Optional[dict[str, Any]]:
    """A foto desta pessoa, vinda do ponto. `None` quando não há nenhuma."""
    try:
        with s.begin_nested():
            linha = s.execute(text("""
                SELECT f.conteudo, f.mime, f.criado_em, TRUE AS escolhida
                  FROM ponto.colaborador_config c
                  JOIN ponto.fotos f ON f.id = c.foto_cadastral_id
                 WHERE c.colaborador_id = :i AND f.conteudo IS NOT NULL
                 UNION ALL
                SELECT f.conteudo, f.mime, f.criado_em, FALSE
                  FROM ponto.marcacoes m
                  JOIN ponto.fotos f ON f.id = m.foto_id
                 WHERE m.colaborador_id = :i AND f.conteudo IS NOT NULL
                 ORDER BY escolhida DESC, criado_em ASC
                 LIMIT 1"""), {"i": colaborador_id}).first()
    except Exception as e:                              # noqa: BLE001
        logger.warning("ERP/pessoas: foto do ponto indisponível — %s", e)
        return None
    if linha is None or not linha[0]:
        return None
    return {"conteudo": bytes(linha[0]), "mime": linha[1] or "image/jpeg",
            "escolhida": bool(linha[3]), "quando": str(linha[2])[:16]}


def tem_foto_do_ponto(s: Session, colaborador_id: int) -> bool:
    """Só o "tem ou não tem", para a ficha não carregar a imagem à toa."""
    try:
        with s.begin_nested():
            return bool(s.execute(text("""
                SELECT 1 FROM ponto.marcacoes m
                  JOIN ponto.fotos f ON f.id = m.foto_id
                 WHERE m.colaborador_id = :i AND f.conteudo IS NOT NULL
                 LIMIT 1"""), {"i": colaborador_id}).first())
    except Exception:                                   # noqa: BLE001
        return False


def o_que_falta(c: Colaborador) -> list[str]:
    """PURA. O que impede esta pessoa de ser admitida de verdade.

    Prestador não precisa de PIS nem de CTPS — e exigir isso dele foi o que, no
    pipe, levou a gente a preencher campo com "0" para o formulário deixar
    salvar.
    """
    vinculo = (c.vinculo or "CTPS").upper()
    contrato = (c.tipo_contrato or "").upper()
    exigidos: list[tuple[str, str]] = list(OBRIGATORIOS_SEMPRE)
    exigidos += list(OBRIGATORIOS_POR_VINCULO.get(vinculo, ()))
    exigidos += list(OBRIGATORIOS_POR_CONTRATO.get(contrato, ()))
    falta = []
    for campo, rotulo in exigidos:
        if (contrato, campo) in NAO_SE_COBRA:
            continue
        # Campo que a tela não mostra para esta pessoa não pode ser cobrado
        # dela — seria pendência impossível de resolver.
        if not campo_aparece(campo, vinculo=vinculo, tipo_contrato=contrato):
            continue
        if not getattr(c, campo, None):
            falta.append(rotulo)
    # Sem repetir: um campo pode entrar por dois caminhos (vínculo e contrato).
    return list(dict.fromkeys(falta))


# ---------------------------------------------------------------------------
# A LEITURA PARA A FOLHA — o ERP passa a ser a fonte
#
# Decisão do dono em 05/11/2026: *"o analisesps na parte de Folha de PGT, ele
# fará a leitura das informações e ponto a partir do ERP pra poder montar os
# dados de pgt. A ideia é essa. E em breve vamos migrar todas essas telas de
# pagamento de colaboradores para o ERP tb, pq o analisesps tb será
# desativado. Estamos num processo de migração entre omie, planilha, pipefy,
# analisesps para ERP."*
#
# Ou seja: o ERP **não escreve em planilha nenhuma**. Quem precisa do cadastro
# LÊ daqui. Esta função é esse contrato, e os nomes dos campos são de propósito
# os mesmos da tabela `analisesps.colaborador` — que é a cópia que a folha usa
# hoje, montada da aba "Dados Documentos". Assim, trocar a leitura da planilha
# por esta chamada é trocar a origem, não reescrever a folha.
#
# POR QUE FUNÇÃO E NÃO ROTA HTTP: os dois módulos rodam no MESMO processo e no
# mesmo banco. Uma rota obrigaria a inventar um segredo novo (o `CLAUDE.md`
# proíbe envvar nova para credencial) e a pagar uma volta de rede dentro da
# própria máquina. A rota existe também, mas para a TELA — conferência e
# exportação por quem opera.
#
# AS TRÊS DÚVIDAS DE 05/11/2026, RESPONDIDAS POR ELE NO MESMO DIA:
#
#   · `tipo` (coluna Z) **é o vínculo**: só tem CTPS e Prestador de Serviço, e é
#     o MESMO dado da coluna D ("Tipo de Cadastro"). Quem faz a subvariação é a
#     coluna AY, "Tipo de Contrato". Então `tipo` sai do vínculo, e não há
#     escolha a fazer. `pagamento` (diarista/mensalista) continua indo porque é
#     outra pergunta — e a folha usa as duas;
#   · `paga_por_beevale` **morreu como regra**: *"não é mais regra, visto que em
#     analisesps podemos gerar somapay ou beevale pra tudo."* Não mando;
#   · `fase` **tem significado, e é direcionamento**: ela diz o que falta fazer
#     naquele cadastro. No ERP isso virou a ETAPA do cadastro, e é ela que vai
#     no campo — não mais a situação crua.
# ---------------------------------------------------------------------------
def para_folha(s: Session, *, so_ativos: bool = True,
               obra_id: Optional[int] = None,
               cpfs: Optional[list[str]] = None) -> list[dict[str, Any]]:
    """O cadastro de quem recebe, na forma que a folha lê. Só leitura.

    `cpfs` (26/11/2026): só estas pessoas — o cálculo dos diaristas pede as do
    ponto do mês, e ler as ~3.500 fichas para usar 400 seria desperdício."""
    from app.apps.erp.db.models.cadastros import Obra

    def dinheiro(v: Any) -> Optional[float]:
        return float(v) if v is not None else None

    def dia(v: Any) -> Optional[str]:
        return v.isoformat() if v else None

    cargos = {c.id: c.nome for c in s.scalars(select(Cargo)).all()}
    convencoes = {c.id: c.nome for c in s.scalars(select(Convencao)).all()}
    obras = {o.id: (o.codigo, o.nome) for o in s.scalars(select(Obra)).all()}
    dependentes: dict[int, int] = {}
    for d in s.scalars(select(ColaboradorDependente).where(
            ColaboradorDependente.salario_familia.is_(True))).all():
        dependentes[d.colaborador_id] = dependentes.get(d.colaborador_id, 0) + 1

    from app.apps.erp.core import obra_atual
    atuais: dict[int, int] = ({r[0]: r[1] for r in s.execute(text(
        "SELECT colaborador_id, obra_id FROM colaborador_obra_atual")).all()}
        if obra_atual.tem_tabela(s) else {})
    saida = []
    consulta = select(Colaborador)
    if cpfs is not None:
        limpos = sorted({_digitos(x) for x in cpfs if len(_digitos(x)) == 11})
        if not limpos:
            return []
        consulta = consulta.where(Colaborador.cpf.in_(limpos))
    for c in s.scalars(consulta).all():
        # ⚠️ "ATIVO" AQUI É DINHEIRO: quem cai fora desta lista não entra na
        # folha. Até 17/11/2026 bastava EXISTIR data de saída para sair — e
        # quem estava cumprindo aviso prévio, trabalhando, saía da folha.
        ativo = ((c.situacao or "ATIVO").upper() == "ATIVO"
                 and not ja_saiu(c.demissao))
        if so_ativos and not ativo:
            continue
        if obra_id and c.obra_id != obra_id:
            continue
        codigo_obra, nome_obra = obras.get(c.obra_id or 0, ("", ""))
        # ⚑ A OBRA ATUAL É A DO PONTO (20/11/2026). Ele: *"Obra atual em
        # análisesps alimenta obra atual do colaborador (…) isso altera custo
        # de obra."* `obra_codigo` = onde a pessoa está batendo; a de cadastro
        # segue em `obra_cadastro`. Sem batida recente, as duas são iguais.
        codigo_atual, nome_atual = obras.get(atuais.get(c.id) or c.obra_id or 0,
                                             (codigo_obra, nome_obra))
        saida.append({
            "cpf": c.cpf, "nome": c.nome,
            "matricula": c.matricula or "", "celular": c.telefone or "",
            # O número do card do Pipefy, enquanto ele existir: é o que liga
            # esta pessoa ao histórico que ficou lá.
            # ⚑ O NÚMERO DO CARD CONTINUA SAINDO ENQUANTO O PIPEFY VIVER.
            # Ele disse que não precisa mais (10/11/2026) — e não precisa, no
            # CADASTRO: ninguém digita nem vê. Mas o Análise de SPs monta com
            # ele o link para o card, e tirar o valor hoje quebraria esse link
            # para as pessoas que vieram da importação. Ele morre junto com o
            # Pipefy, que é o que já está decidido.
            "card_pipefy": c.ref_pipefy or "",
            "id_fortes": c.id_fortes or "",
            "cargo": cargos.get(c.cargo_id or 0, ""),
            "convencao": convencoes.get(c.convencao_id or 0, ""),
            "convencao_categoria": c.convencao_categoria or "",
            "obra_codigo": codigo_atual, "obra_cadastro": codigo_obra,
            "obra_nome": nome_atual,
            # "Tipo" é o vínculo, e só tem dois valores. A subvariação é o
            # tipo de contrato, logo abaixo.
            # ⚠️ VÍNCULO EM BRANCO NÃO VIRA "CTPS" NO ESCURO (17/11/2026).
            #
            # Esta linha devolvia "CTPS" para qualquer valor que não estivesse
            # no mapa — inclusive para o vínculo VAZIO. E a folha decide a
            # diária com `tipo == "Prestador de Serviço" E contrato ==
            # "Autônomo (RPA)"`: um RPA com o vínculo em branco era pago como
            # CTPS, sem erro em lugar nenhum. É o "pagar funcionário de forma
            # equivocada" que ele teme, e acontecia em silêncio.
            #
            # Agora, faltando o vínculo, quem responde é o TIPO DE CONTRATO —
            # que diz isso sem ambiguidade (PJ, RPA, autônomo mensalista,
            # estágio e pró-labore são prestador; as CLTs e o aprendiz, não).
            # Só quando os DOIS estão vazios sobra o "CTPS", e aí fica no log.
            "tipo": _tipo_para_a_folha(c),
            "vinculo": c.vinculo or "CTPS",
            "pagamento": "MENSALISTA" if c.mensalista else "DIARISTA",
            "tipo_contrato": TIPO_CONTRATO_ROTULOS.get(c.tipo_contrato or "",
                                                       c.tipo_contrato or ""),
            "fase": (c.situacao or "ATIVO").upper(),
            "salario": dinheiro(c.salario),
            "valor_diaria": dinheiro(c.valor_diaria),
            "valor_mes": dinheiro(c.valor_mes),
            # ⚠️ "NÃO RECEBE" ZERA O VALOR (17/11/2026). Quem passou a não
            # receber e tinha valor no cadastro mandaria o número velho para a
            # folha — e do outro lado não há nada que o barre.
            "valor_alimentacao": ("" if c.categoria_alimentacao == NAO_RECEBE
                                  else dinheiro(c.aux_alimentacao)),
            # ⚠️ A PALAVRA DA FOLHA, não o rótulo da tela — ver
            # `CATEGORIA_ALIMENTACAO_PARA_FOLHA`. A folha compara TEXTO.
            "modo_alimentacao": CATEGORIA_ALIMENTACAO_PARA_FOLHA.get(
                c.categoria_alimentacao or "", c.categoria_alimentacao or ""),
            "valor_transporte": ("" if c.categoria_transporte == NAO_RECEBE
                                 else dinheiro(c.aux_transporte)),
            # ⚠️ A PALAVRA DA FOLHA, não o rótulo da tela — ver
            # `CATEGORIA_TRANSPORTE_PARA_FOLHA`. Aqui o rótulo da tela
            # QUEBRAVA a folha: ela espera "Vale Transporte" e o rótulo é
            # "Vale-transporte"; espera "Cartão" e o rótulo é "Cartão (não
            # paga em dinheiro)".
            #
            # "Cartão" quer dizer que NÃO se paga em dinheiro, e a folha
            # precisa reconhecer essa palavra: foi ela a origem de pagamento
            # em dobro.
            "modo_transporte": CATEGORIA_TRANSPORTE_PARA_FOLHA.get(
                c.categoria_transporte or "", c.categoria_transporte or ""),
            "valor_gratificacao": dinheiro(c.valor_gratificacao),
            "parcela_unica": "Sim" if c.parcela_unica else "",
            "recebe_via_sp": "Sim" if c.recebe_via_sp else "",
            "cesta_basica_extra": "Sim" if c.cesta_basica_extra else "",
            "vale_refeicao": "Sim" if c.vale_refeicao else "",
            "adicional_transferencia": "Sim" if c.adicional_transferencia else "",
            "observacao_auxilio": c.observacao_auxilio or "",
            "salario_familia": dependentes.get(c.id, 0),
            "pix_tipo": c.pix_tipo or "", "pix_chave": c.pix_chave or "",
            "pis": c.pis or "",
            "data_nascimento": dia(c.data_nascimento),
            "data_inicio": dia(c.data_inicio),
            "data_admissao": dia(c.admissao),
            "aviso_previo": dia(c.aviso_previo),
            "ultimo_dia": dia(c.ultimo_dia),
            "data_saida": dia(c.demissao),
            "ativo": ativo,
        })
    saida.sort(key=lambda x: _sem_acento(x["nome"]))
    return saida


# ===========================================================================
# AS ETAPAS DO CADASTRO — "o que falta fazer nesta pessoa"
#
# O dono, em 05/11/2026, explicando para que serviam as fases do card:
#
# > *"a parte de fase do card ela serve de direcionamento pra entender o que
# > precisa ser feito em relação àquele cadastro. (…) Nós temos o formulário
# > inicial, aí tudo vai para a fase inicial (…) ali o DP analisa as
# > informações, verifica a coerência, e termina de preencher alguns dados que
# > estão dentro dos documentos (…) Agora, isso a gente quer que seja feito via
# > IA, através da leitura dos documentos. Ou seja, a gente vai colocar o mínimo
# > possível de campos. Só os campos que não vão ter dentro de documentos — por
# > exemplo, qual vai ser o cargo, qual é a obra, qual é a empresa."*
#
# E a bifurcação, com as palavras dele:
#
# > *"dependendo se é prestador de serviço, ou se é CTPS, a gente dá um
# > determinado procedimento. Se o cara é prestador de serviço, aquele vínculo
# > de cadastro, ele se resolve apenas internamente no DP da empresa. Se for um
# > PJ (…) tem que fazer um contrato para assinar; se for um diarista, morre por
# > aí; se for um autônomo mensalista, também morre por ali (…) esses cadastros
# > finalizados, a gente já joga eles para cadastro concluído. Aí, quem é
# > carteira assinada, CTPS, a gente precisa fazer contato com a contabilidade
# > para ela fazer o registro formal no eSocial."*
#
# ETAPA ≠ SITUAÇÃO, e confundir as duas foi o defeito do Pipefy: `situacao`
# responde "esta pessoa está na empresa?" e manda na folha; `etapa` responde "o
# que falta fazer neste cadastro?" e manda na fila de trabalho do DP.
# ===========================================================================
# ⚑ SETE ETAPAS, NESTA ORDEM, e ele ditou a lista em 17/11/2026:
#
#   *"Era por isso que eu queria menos fase, porque fica fase demais. Ó,
#    inicial e conferência: não precisa ter duas, isso aqui é uma só.
#    Conferência inicial é para ser a mesma fase. (…) bota inicial, assinar,
#    contabilidade, concluído, afastado e desligado e cancelado. Esse na
#    contabilidade (…) a gente vai chamar de solicitações. Vamos deixar depois
#    de concluído."*
#
# ⚠️ A ORDEM DA TUPLA É A ORDEM DAS COLUNAS DO KANBAN e dos contadores. Mexer
# nela muda a tela; não é lista alfabética nem histórica.
#
# ⚠️ "SOLICITAÇÕES" FICA DEPOIS DE "CONCLUÍDO" de propósito, e isso parece
# errado até entender o fluxo dele: é a fase onde está quem JÁ SAIU e tem
# cadastro por finalizar, mais o que a contabilidade está tratando. Não é um
# passo antes de concluir — é trabalho que sobra depois.
# ⚑ 19/11/2026 — "CONTABILIDADE" PASSOU PARA ANTES DE "CONCLUÍDO", e o
# rótulo deixou de ser "Solicitações". Ele: *"a etapa solicitações, ela perde
# sentido (…) vamos renomear ela para contabilidade e alterar a posição
# dela."* O nome brigava com a tela "Solicitações", e a posição contava a
# história ao contrário: o registro da carteira vem ANTES de concluir.
ETAPAS = ("CADASTRO_INICIAL", "CONTRATO_A_ASSINAR", "NA_CONTABILIDADE",
          "CONCLUIDO", "DESATIVAR", "AFASTADO", "DESLIGADO", "CANCELADO")
# ⚑ "DESATIVAR" (10/12/2026), logo depois de Concluído — pedido dele: *"a gente
# corriqueiramente identifica colaboradores que deixaram de trabalhar,
# simplesmente não estão mais indo trabalhar, e não foi solicitado
# desligamento, eles simplesmente sumiram."* É a fila de quem precisa ser
# desligado. A pessoa CONTINUA ATIVA (situação ATIVO): o desligamento de
# verdade ainda não aconteceu, e o seguro de vida a mostra em destaque.
# ⚑ OS NOMES PERDERAM A PALAVRA "CADASTRO" em 16/11/2026, por pedido dele:
# *"por exemplo, cadastro inicial. Aí tem cadastro concluído. Mas as outras
# você não utilizou cadastro. Enfim, eu acho que esse nome cadastro pode ser
# eliminado. Vai ficar inicial só, concluído, cancelado."* Ele tinha razão: a
# palavra aparecia em três dos oito e faltava nos outros cinco, então não
# distinguia nada — só fazia a lista parecer duas listas.
#
# ⚑ O CÓDIGO (`CADASTRO_INICIAL`) NÃO MUDOU, e isso é de propósito: ele está
# gravado na coluna `etapa` de cada colaborador e em toda linha do histórico de
# etapas. Renomeá-lo exigiria migração para ganhar zero — ninguém vê o código,
# só o rótulo. Quem ler "CADASTRO_INICIAL" no banco está lendo "Inicial".
#
# ⚑ "CONFERÊNCIA" MORREU em 17/11/2026, fundida na "Inicial". Ele: *"inicial e
# conferência, não precisa ter duas, isso aqui é uma só."* Tinha razão: as
# duas queriam dizer "o DP ainda está mexendo neste cadastro", e a fronteira
# entre elas era invenção minha — ninguém sabia dizer quando uma virava a
# outra. O código `EM_CONFERENCIA` sai de circulação; a migração 107 passa
# quem estava nele para `CADASTRO_INICIAL`.
ETAPA_ROTULOS = {
    "CADASTRO_INICIAL": "Inicial",
    "CONTRATO_A_ASSINAR": "Assinar",
    "CONCLUIDO": "Concluído",
    # ⚠️ O CÓDIGO CONTINUA "NA_CONTABILIDADE" e o rótulo é "Solicitações".
    # Parece descuido e não é: o código está gravado na coluna `etapa` de cada
    # colaborador e em toda linha do histórico, e renomeá-lo custaria migração
    # para ganhar zero — ninguém vê o código, só o rótulo. Quem ler
    # "NA_CONTABILIDADE" no banco está lendo "Solicitações".
    "NA_CONTABILIDADE": "Contabilidade",
    "DESATIVAR": "Desativar",
    "AFASTADO": "Afastado",
    "DESLIGADO": "Desligado",
    "CANCELADO": "Cancelado",
    # Fica no mapa só para a ficha antiga e o histórico não aparecerem com o
    # código cru. Não está em `ETAPAS`, então ninguém escolhe mais.
    "EM_CONFERENCIA": "Inicial (nome antigo: Conferência)",
}

# ===========================================================================
# A FASE DO PIPEFY VIRA ETAPA DO ERP — correlação ditada por ele em 16/11/2026
#
# *"O que está no Pipefy como colaboradores afastados vai ficar como afastado
# nas etapas do ERP. O que estiver como cadastro cancelado vai ficar como
# cancelado. O que está como colaboradores desligados vai ficar como
# desligado. O que está como cadastro concluído vai ficar como concluído. O
# que está como cadastro inicial vai ficar como inicial. E o que está como
# cadastros adicionais vai ficar em conferência."*
#
# ⚑ POR QUE ISTO IMPORTA ALÉM DA ARRUMAÇÃO: a fase também diz a SITUAÇÃO da
# pessoa (está na empresa? está afastada? saiu?), e a situação é o último dado
# que faltava para o ponto poder abandonar a planilha do Análise de SPs e
# passar a ler o cadastro do ERP. Ver `CONTEXTO.md`, 16/11/2026.
#
# ETAPA ≠ SITUAÇÃO continua valendo: `etapa` responde "o que falta fazer neste
# cadastro?" e manda na fila do DP; `situacao` responde "esta pessoa está na
# empresa?" e manda na folha e no ponto. A fase do Pipefy misturava as duas, e
# é por isso que uma fase de lá vira DUAS coisas aqui.
#
# A comparação é por PEDAÇO do nome, sem acento e sem caixa, porque o nome da
# fase no pipe tem variação ("Colaboradores Desligados", "Cadastros
# Adicionais") e brigar por plural ou maiúscula perderia a pessoa inteira.
# ===========================================================================
FASE_PIPEFY_PARA_ETAPA = (
    # (pedaço procurado na fase, etapa do ERP, situação)
    ("afastad",              "AFASTADO",         "AFASTADO"),
    ("desligad",             "DESLIGADO",        "DESLIGADO"),
    # "cancelado" antes de "cadastro" para a fase "Cadastro Cancelado" não cair
    # na regra de "cadastro inicial".
    ("cancelad",             "CANCELADO",        "DESLIGADO"),
    # "Cadastros Adicionais" ia para Conferência, que morreu em 17/11/2026
    # (migração 107). Vai para Inicial, que é a mesma coisa agora.
    ("adicion",              "CADASTRO_INICIAL", "ATIVO"),
    ("conclu",               "CONCLUIDO",        "ATIVO"),
    ("inicial",              "CADASTRO_INICIAL", "ATIVO"),
    # ⚑ "SOLICITAÇÕES DP" → NA CONTABILIDADE, e quem decidiu foi ele.
    #
    # Em 17/11/2026 ele apontou que a fase não tinha par (*"Não existe =
    # Solicitações DP"*). Eu a mandei para INICIAL, pelo raciocínio de que
    # "o DP ainda não olhou". Ele corrigiu no mesmo dia, e com o motivo:
    #
    #   *"todos que estiverem na fase do Pipefy Solicitações DP, eu quero que
    #    você correlacione com a etapa Na contabilidade, porque senão eu vou
    #    perder meu controle."*
    #
    # É o dono do processo dizendo o que aquela fase SIGNIFICA na prática: não
    # é "ninguém olhou ainda", é "está na mão da contabilidade, esperando o
    # registro". Misturar com Inicial juntaria duas filas diferentes e tiraria
    # dele a visão de quem está travado fora da empresa.
    #
    # Fica DEPOIS de "desligad" na ordem, de propósito: quem está em
    # Solicitações DP e tem data de saída é desligado pela data, não pela
    # fase — a regra da data de saída, em `planilha_dp`, decide isso.
    ("solicita",             "NA_CONTABILIDADE", "ATIVO"),
)


def etapa_da_fase(fase: Any) -> tuple[Optional[str], Optional[str]]:
    """(etapa, situação) a partir do nome da fase do Pipefy.

    Devolve `(None, None)` quando a fase não é reconhecida — e aí NADA é
    mexido. Chutar a etapa de um cadastro é pior que não preenchê-la: a etapa
    é a fila de trabalho do DP, e uma pessoa posta em "concluído" por engano
    simplesmente some dessa fila.

    ⚠️ CANCELADO VIRA SITUAÇÃO "DESLIGADO", e isto é escolha com motivo: um
    cadastro cancelado é de alguém que nunca chegou a ser da empresa. Deixá-lo
    ATIVO o manteria batendo ponto e aparecendo na folha.
    """
    texto = _sem_acento(str(fase or "")).strip().lower()
    if not texto:
        return None, None
    for pedaco, etapa, situacao in FASE_PIPEFY_PARA_ETAPA:
        if pedaco in texto:
            return etapa, situacao
    return None, None
# O DIRECIONAMENTO: é para isto que a etapa existe. A tela mostra esta frase,
# não o código da etapa — quem abre a fila precisa saber o que FAZER.
ETAPA_O_QUE_FAZER = {
    "CADASTRO_INICIAL": "O DP está com este cadastro: conferir a coerência, "
                        "jogar os documentos para a leitura preencher o resto "
                        "e completar o que faltar.",
    "CONTRATO_A_ASSINAR": "Gerar o contrato do PJ, colher a assinatura e "
                          "arquivar.",
    "CONCLUIDO": "Nada pendente.",
    "NA_CONTABILIDADE": "Solicitação em aberto: a contabilidade está tratando, "
                        "ou é alguém que já saiu com o cadastro por finalizar.",
    "DESATIVAR": "Deixou de vir trabalhar sem pedir desligamento: desligar.",
    "AFASTADO": "Acompanhar o afastamento; a pessoa continua cadastrada.",
    "DESLIGADO": "Pessoa fora da folha.",
    "CANCELADO": "Cadastro abandonado antes de virar gente na empresa.",
    "EM_CONFERENCIA": "Etapa antiga, fundida na Inicial.",
}
# ⚑ A LISTA DE SALTOS PROIBIDOS FOI EMBORA em 17/11/2026, e isto é decisão
# dele, não simplificação minha:
#
#   *"Para mudar a pessoa de etapa, eu tenho que clicar, buscar a pessoa,
#    clicar na pessoa, editar o cadastro em histórico e mudar a etapa. Isso é
#    burrice. (…) a movimentação das pessoas de etapa tem que ser simples.
#    (…) E tem que ter Kanban para poder a gente movimentar."*
#
# A regra antiga existia para impedir um cadastro de pular a conferência. Mas
# ela foi escrita para uma tela em que mover era raro; num quadro que se
# arrasta, ela vira um "não pode" a cada gesto — e quem usa aprende a
# contornar, não a respeitar. A proteção que FICA é a que importa: toda
# mudança vai para o histórico, com quem moveu e por quê.
#
# O mapa continua existindo porque a tela o usa para SUGERIR o caminho natural
# (o que ela mostra primeiro), não para recusar o resto.
ETAPAS_SEGUINTES = {
    "CADASTRO_INICIAL": ("CONTRATO_A_ASSINAR", "NA_CONTABILIDADE", "CONCLUIDO",
                         "CANCELADO"),
    "CONTRATO_A_ASSINAR": ("CONCLUIDO", "NA_CONTABILIDADE", "CANCELADO"),
    "CONCLUIDO": ("NA_CONTABILIDADE", "DESATIVAR", "AFASTADO", "DESLIGADO",
                  "CADASTRO_INICIAL"),
    "DESATIVAR": ("DESLIGADO", "CONCLUIDO"),
    "NA_CONTABILIDADE": ("CONCLUIDO", "AFASTADO", "DESLIGADO", "CANCELADO"),
    "AFASTADO": ("CONCLUIDO", "DESLIGADO"),
    # Readmissão não é mudança de etapa: é vínculo novo (ver `readmitir`), e ela
    # recoloca a pessoa na fila do DP.
    "DESLIGADO": ("CADASTRO_INICIAL",),
    "CANCELADO": ("CADASTRO_INICIAL",),
    "EM_CONFERENCIA": ("CADASTRO_INICIAL",),
}
# As etapas em que o cadastro está PARADO esperando alguém — a fila do DP.
ETAPAS_ABERTAS = ("CADASTRO_INICIAL", "CONTRATO_A_ASSINAR",
                  "NA_CONTABILIDADE")
# Os tipos de contrato de prestador que "morrem no DP", com as palavras dele.
CONTRATOS_QUE_EXIGEM_ASSINATURA = ("PJ",)


def caminho_depois_da_conferencia(c: Colaborador) -> tuple[str, str]:
    """Para onde este cadastro vai quando o DP termina a conferência.

    Devolve (etapa, por quê) — o "por quê" vai para a trilha e para a tela,
    porque a pessoa que opera precisa entender a bifurcação sem decorá-la.
    """
    vinculo = (c.vinculo or "CTPS").upper()
    if vinculo == "PRESTADOR":
        # ⚑ O PJ NÃO PASSA MAIS POR "ASSINAR" (19/11/2026). Ele: *"o passo é
        # a anexação do contrato de prestação de serviço (…) não tem nada a
        # ver com assinar."* Vai para Concluído, e a trava de concluir exige o
        # contrato anexado — sem ele, fica na Inicial com o recado.
        return ("CONCLUIDO",
                "prestador que não é PJ: o vínculo se resolve dentro do DP, "
                "sem contabilidade")
    return ("NA_CONTABILIDADE",
            "carteira assinada: a contabilidade faz o registro formal no "
            "eSocial")


# ⚑ A SITUAÇÃO DE CADA ETAPA (17/11/2026). Ele: *"a situação é um reflexo das
# etapas."* Então a etapa manda, e a situação deixou de ser um campo que alguém
# digita — ver `mover_etapa`.
#
# ⚠️ ESTE MAPA É LIDO PELO PONTO, DE LONGE: `colaboradores.situacao` é o que
# decide quem pode bater ponto, e quem está DESLIGADO também deixa de receber
# aviso da empresa (a trava de 17/11 na mensageria). Mudar uma linha daqui muda
# as duas coisas.
SITUACAO_DA_ETAPA = {
    "CADASTRO_INICIAL": "ATIVO",
    "EM_CONFERENCIA": "ATIVO",     # etapa antiga, mantida para histórico
    "CONTRATO_A_ASSINAR": "ATIVO",
    "CONCLUIDO": "ATIVO",
    "DESATIVAR": "ATIVO",          # ainda não foi desligado de verdade
    "NA_CONTABILIDADE": "ATIVO",
    "AFASTADO": "AFASTADO",
    "DESLIGADO": "DESLIGADO",
    "CANCELADO": "DESLIGADO",
}


# ⚑ O QUE IMPEDE DIZER "CONCLUÍDO" — ver a trava em `mover_etapa`.
#
# A pergunta que esta função responde é estreita de propósito: *este cadastro
# pode ser afirmado como pronto?* Ela NÃO responde "o cadastro está completo"
# (isso é `o_que_falta`, que o DP vê e resolve sem travar nada) nem "a ordem
# das etapas foi respeitada".
#
# ⚠️ E ELA DIZ O QUE DESTRAVA. Trava que só recusa ensina a contornar; trava
# que nomeia o próximo passo ensina o caminho — foi por isso que a lista de
# saltos proibidos antiga não serviu.
def _o_que_impede_concluir(s: Session, c: Colaborador) -> str:
    """Devolve o recado, ou "" quando dá para concluir."""
    vinculo = (c.vinculo or "CTPS").upper()

    # 1. PEDIDO À CONTABILIDADE EM ABERTO: vale para qualquer vínculo. Concluir
    #    com pedido de pé é perder o rastro do que a contabilidade ainda deve.
    abertos = s.execute(text("""
        SELECT numero, template FROM dp_pedidos
         WHERE colaborador_id = :c
           AND situacao IN ('RASCUNHO', 'ENVIADO', 'COBRADO', 'RESPONDIDO',
                            'DIVERGENTE')
         ORDER BY id"""), {"c": c.id}).mappings().all()
    if abertos:
        quais = ", ".join(a["numero"] for a in abertos)
        return (f"Este cadastro tem {len(abertos)} pedido(s) à contabilidade em "
                f"aberto ({quais}). Conclua ou cancele o pedido antes — é na "
                f"aba Demandas do cadastro, ou em DP › Contabilidade.")

    # 2. CARTEIRA ASSINADA PRECISA DO REGISTRO FORMAL. É o caso que ele
    #    descreveu: cadastro de CLT concluído sem a contabilidade ter
    #    registrado no eSocial é cadastro que afirma o que não aconteceu.
    if vinculo == "CTPS":
        houve = s.execute(text("""
            SELECT 1 FROM dp_pedidos
             WHERE colaborador_id = :c AND template = 'ASSINATURA_CTPS'
               AND situacao = 'CONCLUIDO' LIMIT 1"""), {"c": c.id}).first()
        if not houve:
            return ("Carteira assinada se conclui depois do registro formal: "
                    "falta o pedido de Assinatura de CTPS concluído com a "
                    "contabilidade. Abra em Demandas › “Mandar para a "
                    "contabilidade”. Se o registro foi feito fora do sistema, "
                    "abra o pedido e conclua-o com o motivo — fica registrado "
                    "que foi por fora.")

    # 3. PRESTADOR PJ PRECISA DO CONTRATO ASSINADO E ARQUIVADO.
    if vinculo == "PRESTADOR" and (c.tipo_contrato or "") in CONTRATOS_QUE_EXIGEM_ASSINATURA:
        tem = s.execute(text("""
            SELECT 1 FROM documentos
             WHERE colaborador_id = :c
               AND tipo_codigo IN ('CONTRATO-TRABALHO', 'CONTRATO-FORNECEDOR')
             LIMIT 1"""), {"c": c.id}).first()
        if not tem:
            return ("Prestador PJ se conclui com o contrato de prestação de "
                    "serviço anexado. Jogue o contrato na aba Arquivos do "
                    "cadastro.")
    return ""


def mover_etapa(s: Session, colaborador_id: int, para: str,
                usuario: Optional[Usuario], *, motivo: str = "",
                automatico: bool = False, sem_travas: bool = False) -> Colaborador:
    """Move o cadastro de etapa, guardando de onde veio.

    Recusa o salto que a lista de etapas seguintes não prevê — é o que impede
    cadastro pular a conferência dos documentos.
    """
    c = s.get(Colaborador, colaborador_id)
    if c is None:
        raise ErroValidacao("Colaborador não encontrado.")
    para = (para or "").strip().upper()
    if para not in ETAPAS:
        raise ErroValidacao("Etapa desconhecida.")
    de = (c.etapa or "CONCLUIDO").upper()
    if para == de:
        return c
    # ⚑ A TRAVA DE CONCLUIR (17/11/2026) — pedido dele, com o exemplo pronto:
    #
    #   *"Imagina, eu recebo um cadastro para ser enviado à contabilidade. Aí
    #    eu pego aquele cadastro, eu simplesmente concluo ele, jogo para
    #    concluído. Se for uma pessoa que é CLT, fica errado, né? Eu não
    #    completei. E aí, tem trava para isso?"*
    #
    # Não tinha, e a culpa é de uma leitura minha: em 17/11 ele pediu que mover
    # de etapa fosse SIMPLES e ganhasse quadro ("isso é burrice", "tem que ser
    # simples"), e eu tirei a lista de saltos proibidos INTEIRA. Simples não
    # quer dizer sem trava — quer dizer sem atrito onde o atrito não protege
    # nada. Mover do Inicial para Solicitações é gesto livre; dizer "concluído"
    # sobre uma carteira que a contabilidade não registrou é afirmar um fato
    # falso, e o cadastro passa a mentir para a folha e para o eSocial.
    #
    # ⚠️ ESTA É A ÚNICA TRAVA, de propósito. Ela não protege "a ordem das
    # etapas": protege UMA afirmação — "este cadastro está pronto".
    # ⚑ A TRAVA DO AFASTAMENTO (18/11/2026) — pergunta dele: *"Colaborador
    # estava afastado e vai retornar ao trabalho. O que deve ser exigido dele e
    # o que o sistema deve pedir pra travar o simples retorno?"*
    #
    # Antes, "Afastado" era etapa e nada mais, e voltar era arrastar o cartão.
    # As duas pontas passam a ter porta:
    #
    #   · ENTRAR em "Afastado" exige o afastamento registrado (tipo e datas),
    #     porque é o TIPO que decide o que a volta vai exigir. Quem registra é
    #     `afastamentos.abrir`, que mexe na etapa por aqui com
    #     `automatico=True` — então o arrasto no quadro cai nesta recusa, com
    #     a frase que manda a pessoa para o lugar certo.
    #   · SAIR de "Afastado" exige o retorno tratado: `afastamentos.retornar`
    #     confere o exame, guarda a estabilidade e encerra. Arrastar para
    #     qualquer etapa com afastamento em curso cai aqui.
    #
    # ⚑ DESLIGAR CONTINUA LIVRE, e é escolha: quem está afastado pode ser
    # desligado (pedido da própria pessoa, fim de contrato, justa causa).
    # Travar isso prenderia gente num limbo — e a estabilidade, que é o que
    # pesa de verdade, é AVISO na tela do desligamento, não trava.
    # `sem_travas`: a mudança EM LOTE do administrador (10/12/2026) — "só mudar a
    # fase, sem processo". Quem chama (`etapa_em_lote`) já recusou entrar em
    # Afastado e sair de afastamento em curso; o resto passa, registrado.
    if not (automatico or sem_travas):
        from app.apps.erp.core.cadastros import afastamentos as svc_afast
        if para == "AFASTADO":
            raise ErroValidacao(
                "Para afastar alguém, registre o afastamento: o tipo (atestado, "
                "INSS, acidente de trabalho, maternidade) e a data em que "
                "começou. É o tipo que decide o que a volta vai exigir. Abra a "
                "ficha da pessoa e use “Afastar”.")
        if de == "AFASTADO" and para not in ("DESLIGADO", "CANCELADO"):
            if svc_afast.aberto(s, c.id) is not None:
                raise ErroValidacao(
                    f"{c.nome} está com afastamento em curso. A volta não é "
                    "mudança de etapa: abra a ficha e use “Registrar o "
                    "retorno” — o sistema confere o exame de retorno, guarda a "
                    "estabilidade e devolve a pessoa à ativa.")
    # ⚠️ A TRAVA DE CONCLUIR VEM DEPOIS DA DO AFASTAMENTO, e a ordem foi
    # achada por um teste: quem está afastado e é de carteira caía primeiro na
    # recusa do registro formal ("falta o pedido de Assinatura de CTPS") — uma
    # frase verdadeira e inútil, porque o caminho dessa pessoa não é concluir,
    # é registrar o retorno. A recusa que ensina o caminho tem de vir primeiro.
    # ⚑ VOLTAR DO AFASTAMENTO NÃO É CONCLUIR O CADASTRO (17/12/2026). Ele:
    # *"Precisamos informar e ter retorno, mas não podemos travar a pessoa pra
    # voltar ao trabalho."* Quem chega aqui saindo de "Afastado" não tem
    # afastamento em curso (a recusa acima pegaria) — é o afastado que veio
    # do sistema antigo. O cadastro dele já estava concluído antes de afastar;
    # cobrar agora o registro da carteira ou a resposta da contabilidade
    # deixava a pessoa na obra com o ponto recusando. A volta segue a mesma
    # regra do `afastamentos.retornar`: com pedido à contabilidade em aberto,
    # vai para "Na contabilidade" (o ponto libera do mesmo jeito).
    if de == "AFASTADO" and para == "CONCLUIDO" and not (automatico or sem_travas):
        from app.apps.erp.core.cadastros import afastamentos as svc_afast
        para = svc_afast.destino_da_volta(s, c.id)
        sem_travas = True
        motivo = (motivo + " — " if motivo else "") + "voltou do afastamento" + (
            " (segue em Contabilidade: há pedido à contabilidade em aberto)"
            if para == "NA_CONTABILIDADE" else "")
    if para == "CONCLUIDO" and not (automatico or sem_travas):
        falta = _o_que_impede_concluir(s, c)
        if falta:
            raise ErroValidacao(falta)
    # ⚑ NÃO RECUSA MAIS O SALTO (17/11/2026) — ver `ETAPAS_SEGUINTES`. Num
    # quadro que se arrasta, "não pode" a cada gesto ensina a contornar, não a
    # respeitar. O que fica é o registro: quem moveu, de onde, para onde e por
    # quê.
    c.etapa = para
    # ⚑ A ETAPA PASSA A DEFINIR A SITUAÇÃO (17/11/2026). Ele: *"dentro de
    # vínculo e pagamento, a situação é um reflexo das etapas. Não precisa ter
    # mais esse campo."*
    #
    # ⚠️ ISTO TINHA DE VIR ANTES DE TIRAR O CAMPO, e é a parte que faltava:
    # até aqui mover a etapa NÃO mexia na situação. Então tirar o campo
    # deixaria o cadastro sem jeito nenhum de desligar alguém — e a situação é
    # o que o PONTO lê para decidir quem pode bater. Uma pessoa movida para
    # "Desligado" no quadro continuaria batendo ponto, e o aviso da empresa
    # continuaria indo para ela.
    #
    # "Cancelado" vira DESLIGADO por consequência (cadastro que nunca virou
    # gente na empresa), e os demais voltam para ATIVO — inclusive quem volta
    # de um afastamento, que é o caminho da readmissão.
    situacao_nova = SITUACAO_DA_ETAPA.get(para)
    if situacao_nova and (c.situacao or "").upper() != situacao_nova:
        c.situacao = situacao_nova
    s.add(ColaboradorEtapa(colaborador_id=c.id, de=de, para=para,
                           motivo=motivo or None,
                           usuario_id=usuario.id if usuario else None,
                           automatico=automatico))
    registrar_evento(s, "colaborador", c.id, "ETAPA_MUDOU",
                     {"de": de, "para": para, "motivo": motivo,
                      "automatico": automatico},
                     usuario.id if usuario else None)
    s.flush()
    # ⚑ CHEGOU A CONCLUÍDO: a admissão em andamento desta pessoa está
    # completamente atendida e sai da fila de Solicitações (19/11/2026, ele:
    # *"quando o cadastro chega em concluído, eu acho que pode ir sozinho"*).
    if para == "CONCLUIDO":
        from app.apps.erp.core import admissao_processo
        admissao_processo.fechar_concluidas(s, c.id, usuario)
    return c


def concluir_conferencia(s: Session, colaborador_id: int,
                         usuario: Optional[Usuario]) -> dict[str, Any]:
    """O DP terminou de conferir: o sistema decide para onde vai, pelo vínculo.

    A decisão é AUTOMÁTICA de propósito — ela é regra, não escolha, e deixar
    alguém escolher à mão foi o que no Pipefy fez prestador cair na fila da
    contabilidade e ficar lá esperando um e-mail que nunca ia sair.

    O que falta para admitir NÃO impede a conferência: o DP termina de olhar e o
    cadastro segue, com a pendência escrita. Travar aqui faria o cadastro ficar
    parado esperando um papel que a própria contabilidade vai pedir.
    """
    c = s.get(Colaborador, colaborador_id)
    if c is None:
        raise ErroValidacao("Colaborador não encontrado.")
    if (c.etapa or "").upper() not in ("CADASTRO_INICIAL", "EM_CONFERENCIA"):
        raise ErroValidacao(
            "Este cadastro não está na fila do DP — está em "
            f"“{ETAPA_ROTULOS.get(c.etapa or '', c.etapa or '')}”.")
    para, porque = caminho_depois_da_conferencia(c)
    if para == "CONCLUIDO":
        # A conferência move "automático", e o automático pula a trava — que é
        # justamente onde mora a exigência do contrato do PJ.
        falta = _o_que_impede_concluir(s, c)
        if falta:
            raise ErroValidacao(falta)
    mover_etapa(s, c.id, para, usuario, motivo=porque, automatico=True)
    return {"etapa": para, "rotulo": ETAPA_ROTULOS[para], "porque": porque,
            "falta": o_que_falta(c),
            "falta_documento": documentos_que_faltam(s, c.id, c.vinculo)}


def fila_do_cadastro(s: Session, *, etapa: str = "",
                     obra_ids: Optional[list[int]] = None) -> list[dict[str, Any]]:
    """Quem está parado, em que etapa e há quantos dias.

    É o quadro do Pipefy virado lista. O "há quantos dias" vem da trilha, e é a
    pergunta que o quadro respondia de graça só por ser um quadro.
    """
    from app.apps.erp.db.models.cadastros import Obra

    alvo = (etapa or "").strip().upper()
    obras = {o.id: o.codigo for o in s.scalars(select(Obra)).all()}
    desde: dict[int, Any] = {}
    for m in s.scalars(select(ColaboradorEtapa).order_by(
            ColaboradorEtapa.criado_em, ColaboradorEtapa.id)).all():
        desde[m.colaborador_id] = m.criado_em
    hoje = datetime.now(timezone.utc)
    saida = []
    for c in s.scalars(select(Colaborador)).all():
        etapa_dela = (c.etapa or "CONCLUIDO").upper()
        if alvo:
            if etapa_dela != alvo:
                continue
        elif etapa_dela not in ETAPAS_ABERTAS:
            continue
        if obra_ids is not None and c.obra_id not in obra_ids:
            continue
        entrou = desde.get(c.id)
        saida.append({
            "id": c.id, "nome": c.nome, "cpf": c.cpf,
            "obra": obras.get(c.obra_id or 0, ""),
            "vinculo": c.vinculo or "CTPS",
            "etapa": etapa_dela, "etapa_rotulo": ETAPA_ROTULOS.get(etapa_dela, etapa_dela),
            "o_que_fazer": ETAPA_O_QUE_FAZER.get(etapa_dela, ""),
            "desde": entrou.isoformat() if entrou else None,
            "dias_parado": (hoje - entrou).days if entrou else None,
            "falta": o_que_falta(c),
        })
    saida.sort(key=lambda x: (-(x["dias_parado"] or 0), _sem_acento(x["nome"])))
    return saida


# ===========================================================================
# DESFAZER UM CADASTRO CRIADO POR ENGANO (17/11/2026)
#
# Ele, depois de uma importação: *"tem mais gente no ERP do que eu coloquei
# para importar. Só quero os que eu coloquei para importar."*
#
# A causa foi consertada em dois lugares (a rota recusa CPF que não entendeu em
# vez de cair na planilha inteira, e cadastrar quem falta virou opção
# desmarcada). Mas o estrago já estava feito, e sem isto a única saída seria
# apagar gente no banco à mão — que é a pior coisa que existe.
#
# ⚠️ POR QUE APAGAR, E NÃO "INATIVAR": a pessoa nunca foi da empresa no ERP.
# Marcar como desligada deixaria no cadastro alguém que nunca trabalhou, e ela
# apareceria em busca, em lista e em conferência para sempre, confundindo quem
# olha. Cadastro criado por engano é LIXO, não história.
#
# ⚠️ E SÓ APAGA QUEM NÃO TEM MOVIMENTO. Quem já tem título, documento, pedido
# do DP ou batida de ponto não é engano: é gente com vida no sistema. A
# conferência disso NÃO é uma lista de tabelas escrita aqui — é o próprio banco
# que recusa, pelas chaves que ligam as tabelas, e a recusa é capturada e
# explicada. Lista escrita à mão esqueceria uma tabela nova; o banco não.
# ===========================================================================
def criados_recentemente(s: Session, *, horas: int = 48) -> list[dict[str, Any]]:
    """Quem foi CRIADO nas últimas horas, para alguém conferir e desfazer.

    Lê o registro de auditoria, não a tabela: é ele que sabe QUANDO cada
    cadastro nasceu e quem o criou.
    """
    linhas = s.execute(text("""
        SELECT c.id, c.nome, c.cpf, c.situacao, c.etapa,
               e.criado_em, u.nome AS por_quem
          FROM eventos e
          JOIN colaboradores c ON c.id = e.entidade_id
          LEFT JOIN usuarios u ON u.id = e.usuario_id
         WHERE e.entidade_tipo = 'colaborador'
           AND e.acao = 'CRIADO'
           AND e.criado_em >= NOW() - CAST(:janela AS interval)
         ORDER BY e.criado_em DESC, c.nome
    """), {"janela": f"{int(horas)} hours"}).mappings().all()
    return [{"id": l["id"], "nome": l["nome"], "cpf": l["cpf"],
             "situacao": l["situacao"] or "ATIVO", "etapa": l["etapa"] or "",
             "criado_em": l["criado_em"].isoformat() if l["criado_em"] else "",
             "por_quem": l["por_quem"] or "—"} for l in linhas]


# ⚠️ AS TABELAS QUE GUARDAM DINHEIRO LANÇADO.
#
# NÃO servem mais para recusar o apagamento — servem para CONTAR e MOSTRAR.
# Ele foi literal em 17/11/2026, depois de duas recusas minhas: *"não quero
# descobrir, quero EXCLUIR."* Apagar é decisão dele, e ele a tomou.
#
# O que fica é o aviso honesto: se o relatório mostrar número aqui, foi
# apagado lançamento contábil junto, e ele precisa ver isso escrito — não
# descobrir depois.
DINHEIRO_LANCADO = {
    "public.titulos": "título lançado",
    "public.titulo_colaboradores": "rateio de título",
    "public.despesa_colaborador_itens": "item de despesa",
}


def _quem_aponta_para_colaborador(s: Session) -> list[tuple[str, str]]:
    """(tabela, coluna) de tudo que aponta para `colaboradores`, lido do BANCO.

    Lido do banco, e não escrito aqui, porque lista escrita à mão esquece a
    tabela criada depois — e aí o apagamento volta a falhar com um erro que
    ninguém entende. Só vêm as que SEGURAM: as que já apagam em cascata se
    resolvem sozinhas.
    """
    linhas = s.execute(text("""
        SELECT n.nspname || '.' || c.conrelid::regclass::text AS tabela,
               a.attname AS coluna
          FROM pg_constraint c
          JOIN pg_class t ON t.oid = c.conrelid
          JOIN pg_namespace n ON n.oid = t.relnamespace
          JOIN pg_attribute a ON a.attrelid = c.conrelid
                             AND a.attnum = ANY (c.conkey)
         WHERE c.contype = 'f'
           AND c.confrelid = 'public.colaboradores'::regclass
           AND c.confdeltype <> 'c'
    """)).all()
    saida = []
    for tabela, coluna in linhas:
        # O regclass já traz o schema quando não é o `public` do search_path;
        # normaliza para "schema.tabela" sem duplicar.
        nome = tabela.split(".")
        limpo = ".".join(nome[-2:]) if len(nome) >= 2 else "public." + tabela
        if "." not in limpo:
            limpo = "public." + limpo
        saida.append((limpo, coluna))
    return saida


def remover_cadastro(s: Session, colaborador_id: int,
                     usuario: Optional[Usuario], *,
                     levar_junto: bool = False) -> dict[str, Any]:
    """Apaga um cadastro que nunca devia ter existido.

    ⚑ `levar_junto` ENTROU EM 17/11/2026, e o motivo está nas palavras dele.
    A primeira versão recusava quem tivesse QUALQUER coisa pendurada, e ele
    respondeu, olhando a recusa:

        *"Como se nunca fiz nada no ERP?"*
        *"Quero excluir, já disse. Só quero minha lista."*
        *"Não quero descobrir, quero EXCLUIR."*

    Ele tinha razão duas vezes. Primeiro porque o que "segurava" essas pessoas
    era o DOCUMENTO QUE A PRÓPRIA IMPORTAÇÃO ANEXOU e a linha que o ponto
    criou — chamar isso de "movimento no sistema" é chamar de trabalho o
    rastro da carga que ele quer desfazer. Segundo porque, depois de ele
    mandar três vezes, insistir em recusar não é cuidado: é desobedecer.

    Então, com `levar_junto`, TUDO o que aponta para a pessoa morre com ela.
    O que fica no lugar da recusa é o RELATÓRIO: `levou_junto` diz, por
    tabela, quanta coisa foi apagada — e se vier número de título ou de
    despesa, ele vê na tela que lançamento contábil foi junto.
    """
    from sqlalchemy.exc import IntegrityError

    c = s.get(Colaborador, colaborador_id)
    if c is None:
        raise ErroValidacao("Colaborador não encontrado.")
    nome, cpf = c.nome, c.cpf
    levou: dict[str, int] = {}

    if levar_junto:
        # ⚠️ BATIDA DE PONTO NÃO SE APAGA — DESLIGA-SE A PESSOA.
        #
        # Regra dele, em 17/11/2026, logo depois de mandar excluir tudo: *"se
        # por acaso esse bloqueio seja registro no ponto, alterar essa pessoa
        # para Desligado."*
        #
        # E ele está certo pelo motivo mais forte que existe aqui: batida de
        # ponto é REGISTRO LEGAL do REP-P. Quem bateu ponto trabalhou de
        # verdade — não é cadastro criado por engano, é gente, e apagar a
        # marcação dela destruiria a prova da jornada. Desligar tira a pessoa
        # da operação (sai da folha, sai do ponto, sai das listas) e preserva
        # o que a lei manda guardar.
        batidas = 0
        try:
            with s.begin_nested():
                batidas = s.execute(
                    text("SELECT COUNT(*) FROM ponto.marcacoes "
                         "WHERE colaborador_id = :i"), {"i": c.id}).scalar() or 0
        except Exception:                          # noqa: BLE001
            batidas = 0                            # schema do ponto não existe aqui
        if batidas:
            hoje = date.today()
            c.situacao = "DESLIGADO"
            c.etapa = "DESLIGADO"
            if not c.demissao:
                c.demissao = hoje
            # O vínculo fecha junto (14/12/2026) — sem isto, a readmissão
            # recusava quem a exclusão tinha desligado.
            v = vinculo_aberto(s, c.id)
            if v is not None and v.admissao <= c.demissao:
                v.demissao = c.demissao
            registrar_evento(s, "colaborador", c.id, "DESLIGADO",
                             {"nome": nome, "cpf": cpf, "batidas": int(batidas),
                              "motivo": ("não apagada: tem batida de ponto, que é "
                                         "registro legal — desligada no lugar")},
                             usuario.id if usuario else None)
            s.flush()
            return {"nome": nome, "cpf": cpf, "desligada": True,
                    "batidas": int(batidas), "levou_junto": {},
                    "motivo": (f"tem {batidas} batida(s) de ponto — registro legal "
                               "que não se apaga. Foi DESLIGADA em vez de apagada: "
                               "sai da folha, do ponto e das listas, e a jornada "
                               "registrada continua guardada.")}

        # TUDO o que aponta para esta pessoa vai junto — documento, ponto,
        # pedido do DP, divergência, título. As tabelas são DESCOBERTAS no
        # banco, para que a criada no mês que vem não precise ser lembrada
        # aqui; o que apaga em cascata nem aparece, porque se resolve sozinho.
        #
        # ⚠️ Se vier número das tabelas de `DINHEIRO_LANCADO`, foi apagado
        # lançamento contábil. Não é motivo para parar — ele autorizou —, mas
        # TEM de aparecer no relatório, e é por isso que `levou` é devolvido.
        for tabela, coluna in _quem_aponta_para_colaborador(s):
            try:
                with s.begin_nested():
                    r = s.execute(
                        text(f"DELETE FROM {tabela} WHERE {coluna} = :i"),
                        {"i": c.id})
                    if r.rowcount:
                        levou[tabela] = levou.get(tabela, 0) + r.rowcount
            except Exception as erro:              # noqa: BLE001
                logger.warning("remover %s: %s não deu (%s)", cpf, tabela, erro)

    # A auditoria é escrita ANTES: depois do apagamento não há mais id para
    # registrar, e o rastro de quem apagou o quê é o que torna isto
    # defensável numa conferência.
    registrar_evento(s, "colaborador", c.id, "CADASTRO_REMOVIDO",
                     {"nome": nome, "cpf": cpf, "levou_junto": levou,
                      "motivo": "criado por engano em importação"},
                     usuario.id if usuario else None)
    try:
        with s.begin_nested():
            s.delete(c)
            s.flush()
    except IntegrityError:
        raise ErroValidacao(
            f"{nome} não pode ser apagada: ainda há registro ligado a ela no "
            "sistema. Me mande este recado que eu descubro o que é.")
    return {"nome": nome, "cpf": cpf, "levou_junto": levou}


# ---------------------------------------------------------------------------
# ⚑ "SEGURO DE VIDA?" (10/12/2026, migração 144). Ele: *"dentro do cadastro do
# funcionário, exista um campo que pergunte Seguro de Vida? Daí eu possa colocar
# Não e essa pessoa não aparecer na lista de seguro. Todo cadastro poderia
# registrar com Sim."* Fora do ORM de propósito (ver o .sql): sem a coluna, vale
# SIM e nada quebra.
# ---------------------------------------------------------------------------
_coluna_seguro: dict[str, bool] = {}


def tem_coluna_seguro(s: Session) -> bool:
    if not _coluna_seguro.get("existe"):
        _coluna_seguro["existe"] = s.execute(text(
            "SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' "
            "AND table_name = 'colaboradores' AND column_name = 'seguro_vida'")).first() is not None
    return _coluna_seguro["existe"]


def tem_seguro_vida(s: Session, colaborador_id: int) -> bool:
    if not tem_coluna_seguro(s):
        return True
    v = s.execute(text("SELECT seguro_vida FROM colaboradores WHERE id = :i"),
                  {"i": colaborador_id}).scalar()
    return True if v is None else bool(v)


def gravar_seguro_vida(s: Session, colaborador_id: int, valor: Any,
                       usuario: Optional[Usuario] = None) -> None:
    from app.apps.erp.core.comum.auditoria import ErroValidacao as _Erro
    if not tem_coluna_seguro(s):
        raise _Erro("Falta aplicar a atualização do banco (144) para gravar o "
                    "“Seguro de vida?” — Configurações › Aplicar atualizações do banco.")
    if valor is None or str(valor).strip() == "":
        return                      # "—" na caixinha: não mexe
    novo = str(valor).strip().lower() not in ("0", "false", "nao", "não", "n")
    antes = tem_seguro_vida(s, colaborador_id)
    if novo == antes:
        return
    s.execute(text("UPDATE colaboradores SET seguro_vida = :v WHERE id = :i"),
              {"v": novo, "i": colaborador_id})
    registrar_evento(s, "colaborador", colaborador_id, "ALTERADO",
                     {"mudou": [{"campo": "seguro_vida", "de": "Sim" if antes else "Não",
                                 "para": "Sim" if novo else "Não"}]},
                     usuario.id if usuario else None)
