# -*- coding: utf-8 -*-
"""
O PROCESSO DO DESLIGAMENTO — o pedido só se encerra quando a última coisa
acontece.

⚑ PEDIDO DELE, 19/11/2026, com as palavras dele:

> *"É feita a solicitação, o DP analisa, o DP encaminha o pedido para
> contabilidade, para serem feitos registros e etc. A contabilidade retorna a
> documentação rescisória, aí o DP vai encaminhar para quem solicitou, essa
> pessoa que solicitou vai apresentar para o colaborador a documentação, colher
> assinaturas e devolver para o DP. E o DP, além disso, ainda gera o lançamento
> financeiro, que vai ser pago, e pago não só o lançamento financeiro da
> rescisão, como também tem uma segunda obrigação, que é a multa rescisória.
> Vai ser feito esses dois lançamentos pagos, e só então a solicitação se
> encerra. (…) a gente tem que reestruturar todo esse comando para ele
> funcionar do início ao fim e nada dessas ações se perderem."*

**O QUE ACONTECIA ANTES:** "Atender" gravava as datas no cadastro e FECHAVA o
pedido na mesma hora. O resto da cadeia vivia num checklist que ninguém era
obrigado a marcar — e o pedido dizia "atendido" com a rescisão por pagar.

**O QUE MUDA:** atender ABRE o processo (situação "Em andamento"). Cada passo
abaixo tem dono e tem prova. O pedido só se encerra com todos cumpridos — e o
servidor recusa encerrar antes, não a tela.

⚑ **O SISTEMA PROCURA A PROVA ANTES DE PEDIR A MARCAÇÃO.** O pedido à
contabilidade, a volta da documentação e o pagamento dos dois lançamentos são
LIDOS dos registros que já existem; ninguém precisa marcar "paguei" — basta o
lançamento estar pago. Só o que acontece fora do sistema (mandar a
documentação para a obra, receber de volta assinada) é marcado à mão. Passo
marcado à mão é passo que alguém esquece; passo lido é passo que não se perde.

⚑ **O CHECKLIST CONTINUA EXISTINDO, e é outra coisa.** O checklist é a lista de
tarefas do DP, configurável na tela (migração 112) — imprimir a folha de ponto,
montar o malote. Os passos daqui são o PORTÃO do encerramento: o que tem de ter
acontecido para a empresa estar quite com a pessoa.

⚑ **VALE PARA QUEM TEM CARTEIRA.** O desligamento de prestador não tem
contabilidade, rescisão nem multa — continua fechando no atendimento, como era.
"""
from __future__ import annotations

import re

import json
import logging
from datetime import date, timedelta
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.apps.erp.core.comum.auditoria import ErroValidacao, registrar_evento
from app.apps.erp.db.models.cadastros import Usuario

logger = logging.getLogger(__name__)

# A situação do pedido enquanto o processo corre. Não é "Em análise": a análise
# acabou, o DP já registrou a saída — o que falta é a cadeia que vem depois.
EM_ANDAMENTO = "EM_ANDAMENTO"

# ---------------------------------------------------------------------------
# OS PASSOS, na ordem em que acontecem
#
# `como`:
#   · "lido"    — o sistema enxerga sozinho; marcar à mão só com motivo (feito
#                 por fora do sistema), para nada travar;
#   · "marcar"  — acontece fora do sistema; o DP marca;
#   · "titulo"  — o DP liga o lançamento (pelo número da SP); cumpre-se quando
#                 o lançamento estiver PAGO;
#   · "decidir" — a confirmação da continuidade (só existe quando o pedido
#                 disse que a pessoa continua).
# ---------------------------------------------------------------------------
PASSOS: tuple[dict[str, Any], ...] = (
    # ⚑ O ABANDONO DE EMPREGO (17/12/2026) — ver `CONVOCACOES`, mais abaixo.
    # Os três passos vêm ANTES do registro da saída: a justa causa só se
    # aplica depois de a pessoa ter sido chamada e não ter voltado.
    {"codigo": "CONVOCACAO_1", "como": "registrar", "quem": "DP",
     "rotulo": "1ª convocação pelos Correios (telegrama ou carta com AR)",
     "so_na_forma": ("ABANDONO",)},
    {"codigo": "CONVOCACAO_2", "como": "registrar", "quem": "DP",
     "rotulo": "2ª convocação pelos Correios (telegrama ou carta com AR)",
     "so_na_forma": ("ABANDONO",)},
    {"codigo": "CONVOCACAO_DIGITAL", "como": "registrar", "quem": "DP",
     "rotulo": "Convocação por WhatsApp ou e-mail",
     "so_na_forma": ("ABANDONO",)},
    {"codigo": "REGISTRADO", "como": "lido", "quem": "DP",
     "rotulo": "O DP analisou e registrou a saída"},
    {"codigo": "CONTINUIDADE", "como": "decidir", "quem": "DP",
     "rotulo": "Confirmar se a pessoa continua como prestador",
     "so_se_continua": True},
    # ⚑ O AVISO ASSINADO VEM ANTES DA CONTABILIDADE (20/11/2026). Ele: *"Eu
    # dou o aviso da pessoa, solicito o desligamento (…) a colaboradora vai
    # assinar e dispara para o DP. O DP verifica e manda para frente, para a
    # contabilidade. Já com o aviso assinado, datado."* E a ordem: o DP
    # analisa ANTES de a obra apresentar o aviso — nasce no atendimento
    # (`termos.py`). Encerramento de experiência não tem aviso: dispensado.
    {"codigo": "AVISO", "como": "lido", "quem": "obra colhe, DP confere",
     "rotulo": "Aviso prévio assinado pelo colaborador"},
    {"codigo": "CONTABILIDADE", "como": "lido", "quem": "DP",
     "rotulo": "Desligamento comunicado à contabilidade"},
    # ⚑ A SEGUNDA ETAPA (10/12/2026) — ver `etapas_da_rescisao`. Perto da
    # saída, o agente levanta as faltas no ponto, o DP confirma, e o e-mail
    # leva as faltas e pede a documentação. Quando o primeiro pedido já saiu
    # perto da saída (indenizado, saída imediata), as faltas foram junto.
    {"codigo": "FALTAS", "como": "lido", "quem": "agente levanta, DP confirma",
     "rotulo": "Faltas confirmadas e documentação rescisória pedida"},
    {"codigo": "DOCUMENTACAO", "como": "lido", "quem": "Contabilidade",
     "rotulo": "A contabilidade devolveu a documentação rescisória"},
    # ⚑ A IDA E A VOLTA DA ASSINATURA SÃO PELO SISTEMA (19/11/2026). Ele: *"o
    # arquivo precisa ser cobrado pelo Agente e recebido. Imagino que o ideal é
    # enviar via solicitação DP, o agente analisa e o DP valida o recebimento
    # da documentação."* A ida é uma DEVOLUÇÃO para a obra (a mesma pendência
    # do portal, com prazo, que o agente já cobra por WhatsApp); a volta chega
    # pelo portal, o agente confere o arquivo, e o DP valida.
    {"codigo": "ENCAMINHADA", "como": "lido", "quem": "DP",
     "rotulo": "A documentação foi para a obra colher a assinatura"},
    {"codigo": "ASSINADA", "como": "lido", "quem": "obra, e o DP valida",
     "rotulo": "A documentação voltou assinada e o DP validou"},
    # ⚑ O ASO DEMISSIONAL (21/11/2026). Ele: *"O demissional já pode ficar
    # como cobrança do retorno junto com a documentação assinada rescisória,
    # mas por enquanto não é obrigatório."* Vai para a obra junto, e NÃO
    # segura o encerramento (`opcional`).
    {"codigo": "ASO_DEMISSIONAL", "como": "lido", "quem": "obra",
     "rotulo": "ASO demissional (opcional por enquanto)", "opcional": True},
    {"codigo": "RESCISAO_PAGA", "como": "titulo", "quem": "DP e Financeiro",
     "rotulo": "Rescisão (TRCT) lançada e paga"},
    {"codigo": "MULTA_PAGA", "como": "titulo", "quem": "DP e Financeiro",
     "rotulo": "Multa rescisória do FGTS lançada e paga"},
)
CODIGOS = tuple(p["codigo"] for p in PASSOS)

# ⚑ A MULTA DE 40% DO FGTS SÓ EXISTE NA DEMISSÃO SEM JUSTA CAUSA. No pedido de
# demissão e no fim do contrato de experiência (no prazo) não há multa — então
# o passo nasce dispensado, dizendo por quê. Se o DP ligar um lançamento a ele
# mesmo assim, o lançamento vale: há caso (rescisão antecipada da experiência)
# que a forma escolhida não descreve.
SEM_MULTA = {
    "PEDIDO_COLABORADOR": "pedido de demissão não gera multa do FGTS",
    "FIM_EXPERIENCIA": "fim do contrato de experiência no prazo não gera "
                       "multa do FGTS",
    "ABANDONO": "justa causa não gera multa do FGTS",
}

# Situações de lançamento que não contam: o passo volta a pedir um lançamento.
_TITULO_MORTO = ("CANCELADO", "ESTORNADO")


def _tem_tabela(s: Session) -> bool:
    """A migração 114 pode não ter sido aplicada ainda: o código sobe para o
    Render antes de alguém apertar o botão. Sem a tabela, o processo mostra os
    passos lidos e recusa as marcações com recado — não derruba a tela."""
    return s.execute(text(
        "SELECT 1 FROM information_schema.tables "
        " WHERE table_schema = 'public' "
        "   AND table_name = 'dp_desligamento_passos'")).first() is not None


# ---------------------------------------------------------------------------
# Quando o processo se aplica
# ---------------------------------------------------------------------------
def e_processo(tipo: str, vinculo: Optional[str]) -> bool:
    """Desligamento de quem tem carteira. Prestador fecha no atendimento."""
    return tipo == "DESLIGAMENTO" and (vinculo or "CTPS").upper() == "CTPS"


def continua(dados: dict[str, Any]) -> bool:
    """O pedido disse que a pessoa continua como prestador?"""
    return str((dados or {}).get("continua_prestador") or "") == "1"


def inicio_padrao_como_prestador(dados: dict[str, Any]) -> Optional[date]:
    """O dia seguinte ao último dia trabalhado — ou à saída, sem ele.

    ⚑ É O ÚLTIMO DIA, E NÃO A SAÍDA, porque no aviso indenizado a data de
    saída é PROJETADA (último dia + o aviso), e a pessoa que continua começa a
    trabalhar como prestador no dia seguinte ao último dia de carteira — não um
    mês depois. A tela mostra a data e o DP pode trocá-la.
    """
    base = dados.get("ultimo_dia") or dados.get("data_saida")
    if not base:
        return None
    try:
        return date.fromisoformat(str(base)[:10]) + timedelta(days=1)
    except ValueError:
        return None


# ---------------------------------------------------------------------------
# Ler os passos
# ---------------------------------------------------------------------------
def _marcas(s: Session, solicitacao_id: int) -> dict[str, dict[str, Any]]:
    if not _tem_tabela(s):
        return {}
    linhas = s.execute(text("""
        SELECT m.passo, m.situacao, m.titulo_id, m.observacao, m.detalhe,
               m.feito_em, u.nome AS por,
               t.numero_sp, t.status::text AS titulo_status,
               t.valor_liquido
          FROM dp_desligamento_passos m
          LEFT JOIN usuarios u ON u.id = m.feito_por
          LEFT JOIN titulos t ON t.id = m.titulo_id
         WHERE m.solicitacao_id = :s"""), {"s": solicitacao_id}).mappings().all()
    return {l["passo"]: dict(l) for l in linhas}


def _pedido_a_contabilidade(s: Session, sol: dict[str, Any]
                            ) -> Optional[dict[str, Any]]:
    """O pedido de rescisão deste desligamento.

    Ligado pelo número da solicitação quando nasceu do processo; e, para o que
    o DP abriu pela ficha da pessoa, o pedido de desligamento dela aberto
    depois desta solicitação. Os dois caminhos existem na tela, e exigir o
    primeiro faria o processo travar para quem usou o segundo.
    """
    if not sol.get("colaborador_id"):
        return None
    linha = s.execute(text("""
        SELECT id, numero, situacao, prazo, respondido_em, dados, COALESCE(substring(assunto from '\\[((SDP|CT)-[0-9]{4,6}(/[0-9]{1,2})?)\\]'), numero) AS marca
          FROM dp_pedidos
         WHERE template = 'DESLIGAMENTO' AND situacao <> 'CANCELADO'
           AND (solicitacao_id = :sid
                OR (solicitacao_id IS NULL AND colaborador_id = :c
                    AND criado_em >= :desde))
         ORDER BY (solicitacao_id = :sid) DESC NULLS LAST, criado_em DESC
         LIMIT 1"""),
        {"sid": sol["id"], "c": sol["colaborador_id"],
         "desde": sol["criado_em"]}).mappings().first()
    return dict(linha) if linha else None


def _devolucao(s: Session, sol: dict[str, Any],
               pedido: Optional[dict[str, Any]]) -> Optional[dict[str, Any]]:
    """A pendência que levou a documentação para a obra assinar.

    Ligada ao pedido de rescisão (quando nasceu daqui) ou, sem ele, a última
    devolução de documentação rescisória desta pessoa aberta depois do pedido
    de desligamento. Cancelada não conta.
    """
    if not sol.get("colaborador_id"):
        return None
    linha = s.execute(text("""
        SELECT d.id, d.numero, d.situacao, d.prazo, d.cobrancas,
               d.documento_id, d.documento_enviado_id, d.devolvido_em,
               d.criado_em,
               o.codigo AS obra, doc.anexo_id
          FROM dp_devolucoes d
          LEFT JOIN obras o ON o.id = d.obra_id
          LEFT JOIN documentos doc ON doc.id = d.documento_id
         WHERE d.situacao <> 'CANCELADA'
           AND ((:ped IS NOT NULL AND d.pedido_id = :ped)
                OR (d.colaborador_id = :c AND d.documento_esperado = :tipo
                    AND d.criado_em >= :desde))
         ORDER BY d.criado_em DESC, d.id DESC LIMIT 1"""),
        {"ped": pedido["id"] if pedido else None, "c": sol["colaborador_id"],
         "tipo": DOC_ASSINADA, "desde": sol["criado_em"]}).mappings().first()
    return dict(linha) if linha else None


def _devolucao_do_aso(s: Session, sol: dict[str, Any]) -> Optional[dict[str, Any]]:
    """A pendência do ASO demissional desta pessoa, aberta depois do pedido."""
    if not sol.get("colaborador_id"):
        return None
    linha = s.execute(text("""
        SELECT d.id, d.numero, d.situacao, d.prazo, d.devolvido_em, doc.anexo_id
          FROM dp_devolucoes d LEFT JOIN documentos doc ON doc.id = d.documento_id
         WHERE d.colaborador_id = :c AND d.documento_esperado = 'ASO'
           AND d.situacao <> 'CANCELADA' AND d.criado_em >= :desde
         ORDER BY d.id DESC LIMIT 1"""),
        {"c": sol["colaborador_id"], "desde": sol["criado_em"]}).mappings().first()
    return dict(linha) if linha else None


# O tipo do documento que volta assinado (migração 114).
DOC_ASSINADA = "RESCISAO-ASSINADA"


def analisar_devolucao(s: Session, dev: dict[str, Any]) -> list[dict[str, Any]]:
    """O que o agente confere no arquivo que voltou da obra — SEM IA.

    ⚑ O LIMITE, DITO SEM RODEIO: o agente NÃO enxerga assinatura. Ele confere
    o que dá para conferir com o que o sistema já tem — o texto do PDF (tirado
    na hora do arquivamento, sem custo) e o tamanho — e diz quando não deu
    para ler. Quem confirma que está assinado é o DP, olhando o arquivo; por
    isso o passo só se cumpre com a validação dele.

    ⚑ CUSTO: zero idas à internet. O texto e o tamanho já estão no banco.
    """
    if not dev.get("documento_id"):
        return [{"ok": False, "texto": "o arquivo não está ligado à pendência"}]
    doc = s.execute(text("""
        SELECT d.texto, d.colaborador_id, a.tamanho_bytes, a.mime_type,
               c.nome, c.cpf
          FROM documentos d
          JOIN anexos a ON a.id = d.anexo_id
          LEFT JOIN colaboradores c ON c.id = d.colaborador_id
         WHERE d.id = :i"""), {"i": dev["documento_id"]}).mappings().first()
    if doc is None:
        return [{"ok": False, "texto": "o arquivo não foi achado no Arquivo"}]
    achados: list[dict[str, Any]] = [
        {"ok": True, "texto": "o arquivo chegou pelo portal e foi guardado no "
                              "cadastro da pessoa"}]
    if (doc["tamanho_bytes"] or 0) < 2000:
        achados.append({"ok": False, "texto": "o arquivo é muito pequeno — "
                                              "pode estar vazio ou cortado"})
    texto_ = " ".join(str(doc["texto"] or "").split())
    if not texto_:
        achados.append({"ok": None, "texto": "é imagem ou escaneado: não deu "
                                             "para ler o conteúdo — confira à mão"})
    else:
        import re as _re
        digitos = _re.sub(r"\D", "", texto_)
        cpf = _re.sub(r"\D", "", str(doc["cpf"] or ""))
        if cpf and cpf in digitos:
            achados.append({"ok": True, "texto": "o CPF da pessoa está no documento"})
        elif cpf:
            achados.append({"ok": False, "texto": "o CPF da pessoa NÃO aparece no "
                                                  "documento — confira se é dela"})
        if "rescis" not in texto_.lower():
            achados.append({"ok": None, "texto": "não achei a palavra "
                                                 "“rescisão” no texto"})
    if dev.get("documento_enviado_id"):
        foi = s.execute(text("""
            SELECT a.tamanho_bytes FROM documentos d
              JOIN anexos a ON a.id = d.anexo_id WHERE d.id = :i"""),
            {"i": dev["documento_enviado_id"]}).scalar()
        if foi and doc["tamanho_bytes"] and doc["tamanho_bytes"] == foi:
            achados.append({"ok": False, "texto": "o arquivo tem exatamente o "
                            "tamanho do que foi enviado — pode ter voltado SEM "
                            "assinatura"})
    achados.append({"ok": None, "texto": "a assinatura o agente não enxerga: "
                                         "abra o arquivo e confira"})
    return achados


# ---------------------------------------------------------------------------
# O AVISO PRÉVIO PARA A PESSOA ASSINAR (20/11/2026)
# ---------------------------------------------------------------------------
TIPO_DO_TERMO = {"AVISO_TRABALHADO": "AVISO-PREVIO",
                 "AVISO_INDENIZADO": "AVISO-PREVIO",
                 "PEDIDO_COLABORADOR": "PEDIDO-DEMISSAO"}


def precisa_de_aviso(forma: str) -> bool:
    return str(forma or "").upper() in TIPO_DO_TERMO


def _passo_do_aviso(s: Session, sol: dict[str, Any], forma: str,
                    item: dict[str, Any]) -> None:
    from app.apps.erp.core import termos
    if not precisa_de_aviso(forma):
        item["estado"] = "NAO_SE_APLICA"
        item["detalhe"] = ("encerramento do contrato de experiência no prazo "
                           "não tem aviso prévio" if forma == "FIM_EXPERIENCIA"
                           else "justa causa por abandono não tem aviso prévio "
                           "— a prova são as convocações" if forma == FORMA_ABANDONO
                           else "esta forma não tem aviso para assinar")
        return
    if forma == "PEDIDO_COLABORADOR":
        item["rotulo"] = "Pedido de demissão assinado pelo colaborador"
        # A carta é sempre exigida (25/11/2026): sem "feito por fora".
        item["sem_marca_manual"] = True
    t = termos.do_pedido(s, int(sol["id"]))
    if sol.get("situacao") not in (EM_ANDAMENTO, "ATENDIDA"):
        item["detalhe"] = "o DP analisa e atende; aí o documento vai para a obra"
        return
    if t is None:
        item["detalhe"] = ("gere o documento para a obra colher a assinatura"
                           if termos.tem_tabela(s) else
                           "falta aplicar a atualização do banco (117)")
        item["gerar_termo"] = True
        return
    item["termo"] = {"id": t["id"], "numero": t["numero"],
                     "situacao": t["situacao"], "forma": t.get("forma"),
                     "anexo_id": t.get("anexo_id"),
                     "prazo": str(t["prazo"]) if t.get("prazo") else None}
    if termos.concluido(t):
        item["estado"] = "FEITO"
        item["quando"] = _dia(t.get("assinado_em"))
        item["detalhe"] = (f"{t['numero']}: "
                           + termos.FORMA_ROTULOS.get(t.get("forma") or "", "assinado")
                           + (f" em {t['assinado_em']:%d/%m/%Y}" if t.get("assinado_em") else ""))
    elif t["situacao"] == "ABERTO":
        item["estado"] = "AGUARDANDO"
        prazo = t.get("prazo")
        item["detalhe"] = (f"{t['numero']} com a obra {t.get('obra') or ''} para "
                           "colher a assinatura"
                           + (f", prazo {prazo:%d/%m/%Y}" if prazo else "")
                           + (f" — {t['motivo_recusa']}" if t.get("motivo_recusa") else ""))
        item["atrasado"] = bool(prazo and prazo < date.today())
    else:
        item["detalhe"] = (f"{t['numero']} voltou "
                           + termos.FORMA_ROTULOS.get(t.get("forma") or "", "")
                           + " — abra e valide")
        item["termo_a_validar"] = True


def texto_do_aviso(s: Session, sol: dict[str, Any]) -> tuple[str, str, str]:
    """(tipo, título, texto) do documento que a pessoa assina, montado com o
    que o DP aprovou. Linguagem simples e as datas por extenso de número —
    é para ser lido na obra, no celular."""
    from app.apps.erp.core import dp_analise
    d = sol.get("dados") or {}
    forma = str(d.get("forma_desligamento") or "").upper()
    c = s.execute(text("""
        SELECT c.nome, c.cpf, c.admissao, g.nome AS cargo,
               COALESCE(e.razao_social, e.nome_fantasia) AS empresa, e.cnpj
          FROM colaboradores c
          LEFT JOIN cargos g ON g.id = c.cargo_id
          LEFT JOIN empresas e ON e.id = c.empresa_id
         WHERE c.id = :i"""), {"i": sol["colaborador_id"]}).mappings().first()
    aviso = dp_analise._data(d.get("aviso_previo")) or date.today()
    cumpre = str(d.get("cumpre_aviso") or "1") not in ("0",)
    esp = dp_analise.datas_do_aviso(c["admissao"], aviso, forma, cumpre)
    ultimo = dp_analise._data(d.get("ultimo_dia")) or esp["ultimo_dia"]
    br = dp_analise._br
    cpf = "".join(ch for ch in str(c["cpf"] or "") if ch.isdigit())
    cpf_f = f"{cpf[0:3]}.{cpf[3:6]}.{cpf[6:9]}-{cpf[9:11]}" if len(cpf) == 11 else cpf
    quem = (f"{c['nome']}, CPF {cpf_f}, {c['cargo'] or 'colaborador(a)'}, "
            f"admitido(a) em {br(c['admissao'])}")
    empresa = f"{c['empresa'] or 'A empresa'}" + (f" (CNPJ {c['cnpj']})" if c["cnpj"] else "")
    if forma == "PEDIDO_COLABORADOR":
        titulo = "Pedido de demissão"
        texto_ = (f"Eu, {quem}, comunico a {c['empresa'] or 'empresa'} o meu pedido de demissão "
                  f"nesta data, {br(aviso)}.\n\n"
                  + (f"Cumprirei o aviso prévio de 30 dias, trabalhando até "
                     f"{br(ultimo)}." if cumpre else
                     "Peço a dispensa do cumprimento do aviso prévio. Sei que, "
                     "se a empresa não dispensar, os dias não trabalhados podem "
                     "ser descontados (CLT art. 487 §2º)."))
        return "PEDIDO-DEMISSAO", titulo, texto_
    titulo = "Aviso prévio do empregador"
    if forma == "AVISO_INDENIZADO":
        texto_ = (f"{empresa} comunica a {quem} que o seu contrato de trabalho "
                  f"está sendo encerrado, sem justa causa, nesta data, "
                  f"{br(aviso)}.\n\nO aviso prévio de {esp['dias']} dias será "
                  f"INDENIZADO (pago sem trabalho). O último dia de trabalho é "
                  f"{br(ultimo)}. A data de saída, com a projeção do aviso, é "
                  f"{br(esp['data_saida'])}.\n\nAs verbas rescisórias serão "
                  "pagas em até 10 dias (CLT art. 477 §6º).")
    else:
        reducao = str(d.get("reducao_jornada") or "").upper()
        como = ("com a jornada reduzida em 2 horas por dia"
                if reducao == "DUAS_HORAS" else
                "com 7 dias corridos de folga no fim do aviso"
                if reducao == "SETE_DIAS" else
                "com a redução de jornada da lei (2 horas por dia ou 7 dias "
                "corridos no fim), à sua escolha")
        # 30/11/2026: com os 7 dias de folga no fim, o aviso vai até o 30º dia,
        # mas o último dia TRABALHADO é 7 dias antes — o texto diz os dois
        fim_aviso = esp["ultimo_dia"] if reducao == "SETE_DIAS" else ultimo
        texto_ = (f"{empresa} comunica a {quem} que o seu contrato de trabalho "
                  f"será encerrado, sem justa causa, e lhe concede nesta data, "
                  f"{br(aviso)}, o aviso prévio.\n\nO aviso será TRABALHADO "
                  f"por 30 dias, até {br(fim_aviso)}, {como} (CLT art. 488).")
        if reducao == "SETE_DIAS":
            trabalhado = ultimo if ultimo < fim_aviso else fim_aviso - timedelta(days=7)
            texto_ += f" O último dia de trabalho é {br(trabalhado)}."
        if esp["indenizados"]:
            texto_ += (f" Os outros {esp['indenizados']} dias do aviso "
                       "proporcional (Lei 12.506/2011) serão indenizados; a "
                       f"data de saída, com a projeção, é {br(esp['data_saida'])}.")
    return "AVISO-PREVIO", titulo, texto_


def gerar_termo(s: Session, sol: dict[str, Any], usuario: Optional[Usuario],
                dias: int = 2) -> Optional[dict[str, Any]]:
    """Gera o aviso (ou o pedido de demissão) para a obra colher a assinatura.
    Chamado no atendimento; o DP também pode gerar de novo pela tela."""
    from app.apps.erp.core import termos
    from app.apps.erp.core.pessoal_solicitacoes import _evento
    forma = str((sol.get("dados") or {}).get("forma_desligamento") or "").upper()
    if not precisa_de_aviso(forma) or not sol.get("colaborador_id"):
        return None
    if not termos.tem_tabela(s):
        return None
    vivo = termos.do_pedido(s, int(sol["id"]))
    # ⚑ A CARTA QUE A OBRA ANEXOU VALE COMO O PEDIDO ASSINADO (24/11/2026).
    # Ele: *"pode ser que a pessoa na obra já tenha feito a cartinha e a gente
    # vai anexar ao pedido."* Se a obra mandou a carta junto com o pedido de
    # demissão, ela é registrada como o documento assinado (no papel), já
    # conferida — quem atende é o DP, olhando a carta no pedido — e o sistema
    # não gera outro texto para a pessoa assinar de novo.
    if forma == "PEDIDO_COLABORADOR" and vivo is None:
        carta = carta_do_pedido(s, sol)
        if carta is not None:
            return _registrar_carta(s, sol, carta, usuario)
    if vivo is not None and vivo["situacao"] != "CANCELADO":
        if vivo["situacao"] == "ABERTO":
            termos.cancelar(s, vivo["id"], "gerado de novo pelo DP", usuario)
        else:
            raise ErroValidacao(f"{vivo['numero']} já voltou assinado.")
    tipo, titulo, texto_ = texto_do_aviso(s, sol)
    r = termos.abrir(s, colaborador_id=int(sol["colaborador_id"]), tipo=tipo,
                     titulo=titulo, texto_=texto_, solicitacao_id=int(sol["id"]),
                     obra_id=sol.get("obra_id"), dias=dias, usuario=usuario)
    _evento(s, sol["id"], "AVISO_PARA_ASSINAR", {"numero": r["numero"],
                                                 "titulo": titulo}, usuario)
    from app.apps.erp.core.pessoal_solicitacoes import avisar_quem_pediu_que_tem_assinatura
    avisar_quem_pediu_que_tem_assinatura(s, int(sol["id"]), r["numero"], titulo)
    return r


def carta_do_pedido(s: Session, sol: dict[str, Any]) -> Optional[int]:
    """O documento "Pedido de demissão" que a obra anexou ao pedido, se houver."""
    if not sol.get("colaborador_id"):
        return None
    return s.execute(text("""
        SELECT id FROM documentos
         WHERE tipo_codigo = 'PEDIDO-DEMISSAO'
           AND (dp_solicitacao_id = :s
                OR (colaborador_id = :c AND referencia LIKE :ref))
         ORDER BY id DESC LIMIT 1"""),
        {"s": sol["id"], "c": sol["colaborador_id"],
         "ref": f"{sol.get('numero') or '?'} %"}).scalar()


def _registrar_carta(s: Session, sol: dict[str, Any], documento_id: int,
                     usuario: Optional[Usuario]) -> dict[str, Any]:
    """A carta da obra vira o documento assinado do pedido: assinado no papel,
    já validado pelo DP que atendeu. Daí para a frente o processo segue como
    se a pessoa tivesse assinado pelo portal (`termo_voltou`)."""
    from app.apps.erp.core import termos
    from app.apps.erp.core.pessoal_solicitacoes import _evento, termo_voltou
    tipo, titulo, texto_ = texto_do_aviso(s, sol)
    r = termos.abrir(s, colaborador_id=int(sol["colaborador_id"]), tipo=tipo,
                     titulo=titulo,
                     texto_="Carta de pedido de demissão escrita e assinada pelo "
                            "colaborador, anexada pela obra ao pedido "
                            f"{sol.get('numero') or ''}.",
                     solicitacao_id=int(sol["id"]), obra_id=sol.get("obra_id"),
                     usuario=usuario)
    s.execute(text("""
        UPDATE dp_termos SET situacao = 'ASSINADO', forma = 'PAPEL',
               documento_id = :doc, assinado_em = now(),
               conduzido_por_nome = 'carta anexada pela obra',
               validado_por = :u, validado_em = now()
         WHERE id = :i"""),
        {"doc": documento_id, "u": getattr(usuario, "id", None), "i": r["id"]})
    _evento(s, sol["id"], "AVISO", {"texto": "a carta de pedido de demissão que a "
                                    "obra anexou vale como o documento assinado "
                                    f"({r['numero']})"}, usuario)
    termo_voltou(s, int(r["id"]), usuario)
    return r


# ⚑ O AVISO PRÉVIO CORRE EM PARALELO COM A CONTABILIDADE (02/12/2026). Ele:
# *"a assinatura do aviso prévio está como a segunda etapa (…) ela está
# bloqueando a montagem do pedido à contabilidade. Mas é algo que a gente
# precisa correr em paralelo. Porque enquanto a gente aguarda a assinatura do
# aviso, a gente já poder mandar um e-mail à contabilidade solicitando a
# rescisão."* Muda a decisão de 20/11 ("já com o aviso assinado") só para o
# AVISO PRÉVIO: o e-mail da rescisão diz que o aviso segue assinado em seguida,
# e quando ele volta o sistema monta o complemento (`complemento_do_aviso`).
# O PEDIDO DE DEMISSÃO continua esperando a carta (25/11/2026: sem a carta não
# há pedido de demissão).
SO_DEPOIS_DE_ASSINADO = ("PEDIDO_COLABORADOR",)


def aviso_corre_em_paralelo(forma: str) -> bool:
    return str(forma or "").upper() not in SO_DEPOIS_DE_ASSINADO


def aviso_em_coleta(s: Session, solicitacao_id: int) -> str:
    """A linha do e-mail da rescisão quando o aviso ainda está com a obra; ""
    quando não há aviso, ou quando ele já voltou."""
    sol = s.execute(text("SELECT tipo, dados FROM dp_solicitacoes WHERE id = :i"),
                    {"i": solicitacao_id}).mappings().first()
    if sol is None or sol["tipo"] != "DESLIGAMENTO":
        return ""
    forma = str((sol["dados"] or {}).get("forma_desligamento") or "").upper()
    if not precisa_de_aviso(forma) or not aviso_corre_em_paralelo(forma):
        return ""
    if not aviso_pendente(s, solicitacao_id):
        return ""
    from app.apps.erp.core import termos
    t = termos.do_pedido(s, solicitacao_id) if termos.tem_tabela(s) else None
    return ("está com a obra para a assinatura do colaborador"
            + (f" ({t['numero']})" if t else "")
            + " — segue assinado em seguida, neste mesmo assunto")


def complemento_do_aviso(s: Session, solicitacao_id: int,
                         usuario: Optional[Usuario]) -> Optional[dict[str, Any]]:
    """O aviso voltou assinado DEPOIS de a rescisão ter ido: monta o e-mail que
    o leva (rascunho, para o DP ler e enviar). Se a rescisão ainda é rascunho,
    não precisa — o aviso assinado vai anexo nela (`_documentos_assinados`),
    e a linha do corpo é trocada aqui. Não monta duas vezes."""
    from app.apps.erp.core import contabilidade as svc_ct, termos
    sol = s.execute(text("SELECT * FROM dp_solicitacoes WHERE id = :i"),
                    {"i": solicitacao_id}).mappings().first()
    if sol is None or sol["tipo"] != "DESLIGAMENTO" or not sol["colaborador_id"]:
        return None
    if not termos.concluido(termos.do_pedido(s, solicitacao_id)):
        return None
    ped = _pedido_a_contabilidade(s, dict(sol))
    if ped is None:
        return None
    assinado = aviso_assinado(s, solicitacao_id)
    if ped["situacao"] == "RASCUNHO":
        corpo = s.execute(text("SELECT corpo FROM dp_pedidos WHERE id = :i"),
                          {"i": ped["id"]}).scalar() or ""
        linhas = [f"Aviso prévio assinado: {assinado} (segue anexo)"
                  if l.startswith("Aviso prévio: ") else l
                  for l in corpo.split("\n")]
        s.execute(text("UPDATE dp_pedidos SET corpo = :c, atualizado_em = now() "
                       "WHERE id = :i"), {"c": "\n".join(linhas), "i": ped["id"]})
        return None
    ja = s.execute(text("""
        SELECT 1 FROM dp_pedidos WHERE solicitacao_id = :s
           AND template = 'AVISO_ASSINADO' AND situacao <> 'CANCELADO'"""),
        {"s": solicitacao_id}).first()
    if ja is not None:
        return None
    return svc_ct.abrir(s, {
        "template": "AVISO_ASSINADO", "colaborador_id": sol["colaborador_id"],
        "solicitacao_id": solicitacao_id,
        "dados": {"pedido_original": ped["marca"], "aviso_assinado": assinado}},
        usuario)


# ---------------------------------------------------------------------------
# ⚑ O PEDIDO DE RESCISÃO EM DUAS ETAPAS (10/12/2026)
#
# Ele: *"a gente está informando para fazer o registro (…) de que aquele
# colaborador está com aviso, e quando estiver chegando próximo à data de
# saída dele, aí a gente vai informar das faltas e cobrar a documentação
# rescisória. (…) o agente pode fazer esse levantamento das faltas, já gerar
# essa informação para o DP apenas atender (…) Ele vai confirmar aquela
# quantidade de faltas e enviar para a contabilidade."*
#
# A DATA LIMITE é o último dia trabalhado (ou a saída, sem ele): a partir
# dele a empresa tem 10 dias para pagar (CLT art. 477, § 6º), e é até ele
# que a documentação deve voltar. A JANELA é quando a segunda etapa abre:
# antes disso, as faltas ainda vão mudar e a cobrança seria esquecida.
# ---------------------------------------------------------------------------
JANELA_DAS_FALTAS = 7


def _limite(dados: dict[str, Any]) -> Optional[date]:
    chaves = ("data_limite", "ultimo_dia", "data_saida")
    # ⚑ 17/12/2026 — NO ABANDONO o último dia trabalhado é o dia em que a
    # pessoa sumiu, semanas antes; o contrato termina na data da justa causa
    # (a saída), e é dela que correm os 10 dias para pagar.
    if str(dados.get("forma_desligamento") or "").upper() == FORMA_ABANDONO:
        chaves = ("data_limite", "data_saida", "ultimo_dia")
    for k in chaves:
        v = dados.get(k)
        if v:
            try:
                return date.fromisoformat(str(v)[:10])
            except ValueError:
                continue
    return None


def etapas_da_rescisao(s: Session, solicitacao_id: int,
                       hoje: Optional[date] = None) -> dict[str, Any]:
    """O que o pedido de rescisão leva sobre as etapas: `data_limite` e, se o
    último dia está mais longe que a janela, `duas_etapas`."""
    hoje = hoje or date.today()
    dados = s.execute(text("SELECT dados FROM dp_solicitacoes WHERE id = :i"),
                      {"i": solicitacao_id}).scalar() or {}
    limite = _limite(dados)
    if limite is None:
        return {}
    saida = {"data_limite": limite.isoformat()}
    if (limite - hoje).days > JANELA_DAS_FALTAS:
        saida["duas_etapas"] = "1"
    return saida


def _aviso_devolvido_em(s: Session, pedido_id: int) -> Optional[date]:
    em = s.execute(text("""SELECT max(criado_em) FROM dp_pedido_eventos
                            WHERE pedido_id = :p AND tipo = 'AVISO_DEVOLVIDO'"""),
                   {"p": pedido_id}).scalar()
    return em.date() if em else None


def so_o_aviso_voltou(s: Session, sol: dict[str, Any],
                      usuario: Optional[Usuario]) -> dict[str, Any]:
    """O DP diz: o que a contabilidade mandou é só o aviso prévio, não a
    documentação rescisória. O pedido volta a esperar, e o passo das faltas
    reabre quando o desligamento é de aviso (ver `em_duas_etapas`)."""
    from app.apps.erp.core import contabilidade as svc_ct
    from app.apps.erp.core.pessoal_solicitacoes import _evento
    _exigir_em_andamento(sol)
    ped = _pedido_a_contabilidade(s, sol)
    a_conferir = ped is not None and (ped.get("dados") or {}).get("retorno_a_conferir")
    if ped is None or (ped["situacao"] != "RESPONDIDO" and not a_conferir):
        raise ErroValidacao("Não há retorno da contabilidade para desfazer neste pedido.")
    if a_conferir:
        svc_ct.retipar_como_aviso(s, int(ped["id"]), int(a_conferir))
    r = svc_ct.aviso_no_lugar_da_rescisao(s, int(ped["id"]), None, usuario,
                                          motivo="o DP conferiu")
    _evento(s, sol["id"], "AVISO_NAO_E_RESCISAO", {"pedido": ped["marca"]}, usuario)
    return {**r, "aviso_texto": f"{ped['marca']} voltou a esperar a documentação "
                                "rescisória. O arquivo ficou no Arquivo da pessoa, "
                                "como aviso prévio."}


def a_rescisao_voltou(s: Session, sol: dict[str, Any],
                      usuario: Optional[Usuario]) -> dict[str, Any]:
    """O DP conferiu o arquivo "a conferir": é a documentação rescisória."""
    from app.apps.erp.core import contabilidade as svc_ct
    from app.apps.erp.core.pessoal_solicitacoes import _evento
    _exigir_em_andamento(sol)
    ped = _pedido_a_contabilidade(s, sol)
    if ped is None:
        raise ErroValidacao("Este desligamento não tem pedido à contabilidade.")
    r = svc_ct.e_a_rescisao(s, int(ped["id"]), usuario)
    _evento(s, sol["id"], "RESCISAO_CONFIRMADA_PELO_DP", {"pedido": ped["marca"]}, usuario)
    return r


def _enviado_em(s: Session, pedido_id: int) -> Optional[date]:
    em = s.execute(text("""SELECT min(criado_em) FROM dp_pedido_eventos
                            WHERE pedido_id = :p AND tipo = 'ENVIADO'"""),
                   {"p": pedido_id}).scalar()
    return em.date() if em else None


def em_duas_etapas(s: Session, pedido: Optional[dict[str, Any]],
                   dados_da_solicitacao: Optional[dict[str, Any]] = None) -> bool:
    """O pedido de rescisão é da regra de duas etapas (o aviso agora; as
    faltas e a documentação perto da saída)?

    ⚑ 30/12/2026 — o PEDIDO ANTIGO TAMBÉM. Os desligamentos enviados antes de
    10/12/2026 não têm a marca, e o passo das faltas dizia "foram junto" de
    quem saiu com 28 dias de aviso pela frente: as faltas do aviso nunca
    seriam informadas, e a documentação nunca seria pedida. Sem a marca, vale
    a conta: enviado mais longe do último dia que a janela — e a documentação
    ainda não voltou (pedido já respondido segue como estava).
    """
    if not pedido:
        return False
    pd = pedido.get("dados") or {}
    if pd.get("duas_etapas"):
        return True
    if pedido.get("situacao") not in ("ENVIADO", "COBRADO"):
        return False
    limite = _limite(pd) or _limite(dados_da_solicitacao or {})
    enviado = _enviado_em(s, int(pedido["id"]))
    return bool(limite and enviado and (limite - enviado).days > JANELA_DAS_FALTAS)


def _complemento_das_faltas(s: Session, solicitacao_id: int) -> Optional[dict[str, Any]]:
    linha = s.execute(text("""
        SELECT id, numero, situacao, dados,
               COALESCE(substring(assunto from '\\[((SDP|CT)-[0-9]{4,6}(/[0-9]{1,2})?)\\]'), numero) AS marca
          FROM dp_pedidos
         WHERE solicitacao_id = :s AND template = 'DESLIGAMENTO_FALTAS'
           AND situacao <> 'CANCELADO'
         ORDER BY id DESC LIMIT 1"""), {"s": solicitacao_id}).mappings().first()
    return dict(linha) if linha else None


def _passo_das_faltas(s: Session, sol: dict[str, Any], pedido: Optional[dict],
                      item: dict[str, Any], hoje: date) -> None:
    if pedido is None or pedido["situacao"] == "RASCUNHO":
        item["detalhe"] = "depois do pedido à contabilidade"
        return
    pd = pedido.get("dados") or {}
    if not em_duas_etapas(s, pedido, sol.get("dados")):
        item["estado"] = "FEITO"
        item["detalhe"] = (f"as faltas foram junto com o {pedido['marca']}"
                           if pd.get("faltas") not in (None, "") else
                           f"pedida junto com o {pedido['marca']}")
        return
    comp = _complemento_das_faltas(s, int(sol["id"]))
    limite = _limite(pd) or _limite(sol.get("dados") or {})
    if limite:
        item["data_limite"] = limite.isoformat()
    if comp is not None and comp["situacao"] != "RASCUNHO":
        item["estado"] = "FEITO"
        item["detalhe"] = (f"{comp['marca']} enviado: "
                           f"{(comp.get('dados') or {}).get('faltas', '?')} falta(s)")
        return
    if comp is not None:
        item["detalhe"] = f"{comp['marca']} montado e ainda não enviado"
        item["pedido"] = {"id": comp["id"], "numero": comp["numero"],
                          "marca": comp["marca"], "situacao": comp["situacao"]}
        item["na_janela"] = True
        item["atrasado"] = bool(limite and hoje >= limite)
        return
    abre = (limite - timedelta(days=JANELA_DAS_FALTAS)) if limite else None
    if abre and hoje < abre:
        item["estado"] = "AGUARDANDO"
        item["detalhe"] = (f"a partir de {abre:%d/%m/%Y} o agente levanta as faltas "
                           f"no ponto e o DP confirma — documentação até {limite:%d/%m/%Y}")
        item["abre_em"] = abre.isoformat()
        return
    item["na_janela"] = True
    item["detalhe"] = ("confira as faltas que o agente levantou e peça a "
                       "documentação rescisória"
                       + (f" — ela precisa chegar até {limite:%d/%m/%Y}" if limite else ""))
    item["atrasado"] = bool(limite and hoje >= limite)


def faltas_sugeridas(s: Session, sol: dict[str, Any],
                     hoje: Optional[date] = None) -> dict[str, Any]:
    """O levantamento do agente: as faltas no ponto até agora, com a conta.
    Um espelho do ponto — só quando o DP abre a confirmação."""
    from app.apps.erp.core import dp_analise
    dados = sol.get("dados") or {}
    limite = _limite(dados)
    if not sol.get("colaborador_id") or limite is None:
        return {"disponivel": False, "motivo": "sem o último dia no pedido"}
    f = dp_analise.faltas_no_ponto(int(sol["colaborador_id"]), limite, hoje)
    if not f.get("disponivel"):
        return f
    br = lambda v: date.fromisoformat(v).strftime("%d/%m/%Y")  # noqa: E731
    texto = (f"pelo ponto, de {br(f['inicio'])} a {br(f['fim'])}: "
             f"{f['integrais']} falta(s) de dia inteiro sem justificativa")
    if f["dias"]:
        texto += " (" + ", ".join(br(x)[:5] for x in f["dias"]) + ")"
    if f.get("meias"):
        texto += (f"; meia falta em {len(f['meias'])} dia(s) ("
                  + ", ".join(br(x)[:5] for x in f["meias"]) + ")")
    if f.get("dsr_estimado"):
        texto += f"; DSR estimado: {f['dsr_estimado']} (1 por semana com falta)"
    if f.get("reducao_do_aviso"):
        texto += (f"; os {len(f['reducao_do_aviso'])} dia(s) da redução do aviso ("
                  + ", ".join(br(x)[:5] for x in f["reducao_do_aviso"]) + ") não são falta")
    if f["parciais"]:
        texto += (f"; mais {len(f['parciais'])} dia(s) com horas a menos, que "
                  "não entram neste número")
    if f["parcial_ate_hoje"]:
        texto += (f". O último dia ({limite:%d/%m/%Y}) ainda não chegou: os dias "
                  "que faltam não estão contados")
    return {**f, "texto": texto + ".",
            "periodo": f"{br(f['inicio'])} a {br(f['fim'])}"}


def pedir_faltas(s: Session, sol: dict[str, Any], dados: dict[str, Any],
                 usuario: Optional[Usuario]) -> dict[str, Any]:
    """O DP confirmou as faltas: grava no pedido e monta o e-mail (rascunho,
    para ler e enviar — como todo e-mail à contabilidade)."""
    from app.apps.erp.core import contabilidade as svc_ct
    from app.apps.erp.core.pessoal_solicitacoes import _evento
    _exigir_em_andamento(sol)
    ped = _pedido_a_contabilidade(s, sol)
    if ped is None or ped["situacao"] == "RASCUNHO":
        raise ErroValidacao("Primeiro envie o pedido de rescisão à contabilidade.")
    if not em_duas_etapas(s, ped, sol.get("dados")):
        raise ErroValidacao(f"As faltas já foram junto com o {ped['marca']}.")
    comp = _complemento_das_faltas(s, int(sol["id"]))
    if comp is not None and comp["situacao"] != "RASCUNHO":
        raise ErroValidacao(f"As faltas já foram enviadas ({comp['marca']}).")
    try:
        n = int(str(dados.get("faltas")).strip())
    except (TypeError, ValueError):
        raise ErroValidacao("Informe o número de faltas (0 se não houve).")
    if n < 0 or n > 60:
        raise ErroValidacao("Número de faltas fora do esperado.")
    if comp is not None:
        s.execute(text("UPDATE dp_pedidos SET situacao = 'CANCELADO', "
                       "atualizado_em = now() WHERE id = :i"), {"i": comp["id"]})
    s.execute(text("""
        UPDATE dp_solicitacoes
           SET dados = dados || jsonb_build_object('faltas_a_descontar', CAST(:n AS text))
         WHERE id = :i"""), {"n": n, "i": sol["id"]})
    limite = _limite(ped.get("dados") or {}) or _limite(sol.get("dados") or {})
    novo = svc_ct.abrir(s, {
        "template": "DESLIGAMENTO_FALTAS", "colaborador_id": sol["colaborador_id"],
        "solicitacao_id": sol["id"],
        "dados": {"pedido_original": ped["marca"], "faltas": str(n),
                  "periodo": str(dados.get("periodo") or ""),
                  "data_limite": limite.isoformat() if limite else "",
                  "observacao": str(dados.get("observacao") or "")}}, usuario)
    _evento(s, sol["id"], "FALTAS_CONFIRMADAS",
            {"faltas": n, "pedido": novo["numero"]}, usuario)
    return {"pedido_id": novo["id"], "numero": novo["numero"],
            "aviso": f"{n} falta(s) confirmada(s). Confira o e-mail e envie."}


def aviso_pendente(s: Session, solicitacao_id: int) -> str:
    """O motivo de a rescisão ainda não poder ir à contabilidade, ou ""."""
    sol = s.execute(text("SELECT id, tipo, situacao, colaborador_id, dados, "
                         "criado_em, numero FROM dp_solicitacoes WHERE id = :i"),
                    {"i": solicitacao_id}).mappings().first()
    if sol is None or sol["tipo"] != "DESLIGAMENTO":
        return ""
    forma = str((sol["dados"] or {}).get("forma_desligamento") or "").upper()
    if not precisa_de_aviso(forma):
        return ""
    marcas = _marcas(s, solicitacao_id)
    m = marcas.get("AVISO")
    if m and m["situacao"] in ("FEITO", "NAO_SE_APLICA"):
        return ""
    from app.apps.erp.core import termos
    if not termos.tem_tabela(s):
        return ""
    if termos.concluido(termos.do_pedido(s, solicitacao_id)):
        return ""
    if forma == "PEDIDO_COLABORADOR":
        return ("A carta de pedido de demissão ainda não voltou assinada pelo "
                "colaborador (ou o DP ainda não validou). Sem ela a rescisão "
                "não vai à contabilidade.")
    return ("O aviso prévio ainda não voltou assinado pelo colaborador (ou o DP "
            "ainda não validou). A rescisão vai à contabilidade com o aviso "
            "assinado — ou marque o passo como feito por fora do sistema.")


def montar_rescisao(s: Session, sol: dict[str, Any],
                    usuario: Optional[Usuario]) -> Optional[dict[str, Any]]:
    """O pedido de rescisão à contabilidade, montado com o que o DP aprovou —
    o mesmo que o botão da tela monta. Não monta duas vezes."""
    from app.apps.erp.core import contabilidade as svc_ct
    if _pedido_a_contabilidade(s, sol) is not None:
        return None
    d = sol.get("dados") or {}
    return svc_ct.abrir(s, {
        "template": "DESLIGAMENTO", "colaborador_id": sol["colaborador_id"],
        "solicitacao_id": sol["id"],
        "dados": {"forma_desligamento": d.get("forma_desligamento"),
                  "data_saida": d.get("data_saida"),
                  "faltas": d.get("faltas_a_descontar"),
                  "continua_prestador": d.get("continua_prestador"),
                  "observacao": d.get("observacao")}}, usuario)


def aviso_assinado(s: Session, solicitacao_id: int) -> str:
    """A linha que vai no e-mail da rescisão: qual aviso, quando, como."""
    from app.apps.erp.core import termos
    t = termos.do_pedido(s, solicitacao_id)
    if not termos.concluido(t):
        return ""
    quando = t.get("assinado_em")
    return (f"{t['numero']}, {termos.FORMA_ROTULOS.get(t.get('forma') or '', '')}"
            + (f", em {quando:%d/%m/%Y}" if quando else ""))


def _dia(v: Any) -> Optional[str]:
    """Data (ou data e hora) → 'aaaa-mm-dd'; vazio → None."""
    if not v:
        return None
    if isinstance(v, str):
        return v[:10]
    return (v.date() if hasattr(v, "date") and callable(v.date) else v).isoformat()[:10]


def _quando(s: Session, sol: dict[str, Any], cod: str, m: Optional[dict],
            pedido: Optional[dict], dev: Optional[dict]) -> Optional[str]:
    """⚑ A DATA DE CADA PASSO (17/12/2026). Ele: *"cada ação dessa, nem sempre
    aparece a data (…) o DP analisou e registrou a saída, mas não tem a data
    que isso aconteceu."* O dia em que o passo foi CUMPRIDO, lido de onde o
    sistema já guarda: o atendimento, o envio do e-mail, a volta do documento,
    o pagamento. None quando não há registro (o passo marcado pelo sistema
    antes de existir a data)."""
    try:
        with s.begin_nested():     # consulta que falhe não envenena a transação
            return _quando_bruto(s, sol, cod, m, pedido, dev)
    except Exception:                                    # noqa: BLE001 — a data é enfeite, nunca derruba a tela
        logger.warning("ERP/DP: não consegui a data do passo %s", cod, exc_info=True)
        return None


def _quando_bruto(s: Session, sol: dict[str, Any], cod: str, m: Optional[dict],
                  pedido: Optional[dict], dev: Optional[dict]) -> Optional[str]:
    if cod == "REGISTRADO":
        return _dia(s.execute(text(
            "SELECT atendido_em FROM dp_solicitacoes WHERE id = :i"),
            {"i": sol["id"]}).scalar())
    if cod in ("CONTABILIDADE", "FALTAS") and pedido:
        alvo = pedido["id"]
        if cod == "FALTAS":
            comp = _complemento_das_faltas(s, int(sol["id"]))
            alvo = comp["id"] if comp else pedido["id"]
        return _dia(s.execute(text("""
            SELECT min(criado_em) FROM dp_pedido_eventos
             WHERE pedido_id = :p AND tipo = 'ENVIADO'"""), {"p": alvo}).scalar())
    if cod == "DOCUMENTACAO" and pedido:
        return _dia(pedido.get("respondido_em"))
    if cod == "ENCAMINHADA" and dev:
        return _dia(dev.get("criado_em"))
    if cod == "ASSINADA":
        return _dia((m or {}).get("feito_em") or (dev or {}).get("devolvido_em"))
    if cod == "ASO_DEMISSIONAL":
        aso = _devolucao_do_aso(s, sol)
        return _dia((aso or {}).get("devolvido_em"))
    if cod in ("RESCISAO_PAGA", "MULTA_PAGA") and m and m.get("titulo_id"):
        return _dia(s.execute(text("""
            SELECT max(pg.data_pagamento) FROM pagamentos pg
              JOIN parcelas pa ON pa.id = pg.parcela_id
             WHERE pa.titulo_id = :t"""), {"t": m["titulo_id"]}).scalar())
    return _dia((m or {}).get("feito_em"))


def passos(s: Session, sol: dict[str, Any]) -> dict[str, Any]:
    """Os passos deste desligamento, cada um com estado e o que fazer.

    `sol` é o pedido como `pessoal_solicitacoes.ler` monta (precisa de `id`,
    `colaborador_id`, `situacao`, `dados`, `criado_em`).

    Estados: FEITO · NAO_SE_APLICA · PENDENTE · AGUARDANDO (a bola está com
    outra pessoa, e o sistema está olhando).
    """
    dados = sol.get("dados") or {}
    marcas = _marcas(s, int(sol["id"]))
    registrado = sol.get("situacao") in (EM_ANDAMENTO, "ATENDIDA")
    pedido = _pedido_a_contabilidade(s, sol)
    dev = _devolucao(s, sol, pedido)
    forma = str(dados.get("forma_desligamento") or "")
    hoje = date.today()
    saida = []

    for p in PASSOS:
        # O passo aparece também depois de um "não continua" — senão a
        # decisão sumiria da lista justamente de quem mudou de ideia.
        if p.get("so_se_continua") and not (
                continua(dados) or dados.get("continuidade_revista")):
            continue
        if p.get("so_na_forma") and forma.upper() not in p["so_na_forma"]:
            continue
        m = marcas.get(p["codigo"])
        item = {"codigo": p["codigo"], "rotulo": p["rotulo"], "quem": p["quem"],
                "como": p["como"], "estado": "PENDENTE", "detalhe": "",
                "por": (m or {}).get("por") or "",
                "em": (m["feito_em"].isoformat() if m and m.get("feito_em")
                       else None),
                "observacao": (m or {}).get("observacao") or ""}
        cod = p["codigo"]

        if p["como"] == "registrar":
            _passo_da_convocacao(sol, dados, m, item, hoje)
            saida.append(item)
            continue

        # Marca explícita do DP vale por cima do que o sistema lê — inclusive
        # "não se aplica", que só existe com motivo escrito.
        if (m and m["situacao"] in ("FEITO", "NAO_SE_APLICA")
                and cod != "CONTINUIDADE"
                and not (cod == "ASSINADA" and (m.get("detalhe") or {}).get("validada"))):
            item["estado"] = m["situacao"]
            item["detalhe"] = ("marcado à mão" if m["situacao"] == "FEITO"
                               else "dispensado")
            # a SP lançada fora do ERP (Pipefy/Omie) — 10/12/2026
            externa = (m.get("detalhe") or {}) if m["situacao"] == "FEITO" else {}
            if externa.get("externa"):
                item["detalhe"] = f"SP {externa.get('numero_sp')} (lançada fora do ERP)"
            item["quando"] = _dia(m.get("feito_em"))
            saida.append(item)
            continue

        if cod == "REGISTRADO":
            item["estado"] = "FEITO" if registrado else "PENDENTE"
            item["detalhe"] = ("datas da saída gravadas" if registrado
                               else "atender o pedido grava as datas")

        elif cod == "CONTINUIDADE":
            inicio = inicio_padrao_como_prestador(dados)
            item["inicio_padrao"] = inicio.isoformat() if inicio else None
            from app.apps.erp.core.cadastros import pessoas as svc_pessoas
            item["tipos_contrato"] = [
                {"valor": c, "rotulo": svc_pessoas.TIPO_CONTRATO_ROTULOS[c]}
                for c in svc_pessoas.TIPOS_CONTRATO_PRESTADOR]
            if m and m["situacao"] == "FEITO":
                item["estado"] = "FEITO"
                decidiu = (m.get("detalhe") or {}).get("continua")
                item["detalhe"] = ("confirmado: passou a prestador"
                                   if decidiu else
                                   "confirmado: NÃO continua — desligado")
            elif not registrado:
                item["detalhe"] = "depois de registrar a saída"
            elif inicio and hoje < inicio:
                item["estado"] = "AGUARDANDO"
                item["detalhe"] = (f"confirmar a partir de {inicio:%d/%m/%Y}, o "
                                   "dia seguinte ao último dia de carteira — "
                                   "até lá a pessoa segue de carteira")
            else:
                atraso = (hoje - inicio).days if inicio else 0
                item["detalhe"] = (
                    "o último dia de carteira já passou: confirme se a pessoa "
                    "continua — enquanto não confirmar, ela segue ativa como "
                    "CTPS" + (f" (há {atraso} dia(s))" if atraso else ""))
                item["atrasado"] = atraso > 0

        elif cod == "AVISO":
            _passo_do_aviso(s, sol, forma, item)

        elif cod == "CONTABILIDADE":
            if pedido is None:
                item["detalhe"] = "abrir o pedido de rescisão à contabilidade"
            elif pedido["situacao"] == "RASCUNHO":
                item["detalhe"] = f"{pedido['marca']} montado e ainda não enviado"
            else:
                item["estado"] = "FEITO"
                item["detalhe"] = f"{pedido['marca']} enviado"
            if pedido:
                item["pedido"] = {"id": pedido["id"], "numero": pedido["numero"],
                                  "marca": pedido["marca"],
                                  "situacao": pedido["situacao"]}

        elif cod == "FALTAS":
            _passo_das_faltas(s, sol, pedido, item, hoje)

        elif cod == "DOCUMENTACAO":
            # ⚑ 01/12/2026 — o passo seguinte já feito prova que a documentação
            # voltou, mesmo que por fora (WhatsApp, e-mail pessoal). Ele: "nós
            # já avançamos a etapa (…) ele tá cobrando algo da contabilidade mas
            # que já afirmamos ter encaminhado pra obra."
            depois = _passo_seguinte_feito(marcas, dev)
            if pedido is None or pedido["situacao"] == "RASCUNHO":
                item["detalhe"] = "depois do pedido à contabilidade"
            elif depois and pedido["situacao"] in ("ENVIADO", "COBRADO"):
                item["estado"] = "FEITO"
                item["detalhe"] = ("voltou por fora do sistema — a documentação já foi "
                                   "para a obra")
            elif pedido["situacao"] in ("RESPONDIDO", "CONCLUIDO"):
                item["estado"] = "FEITO"
                item["detalhe"] = f"voltou no {pedido['marca']}"
                # ⚑ 30/12/2026 — o DP corrige quando o que voltou era só o aviso.
                if pedido["situacao"] == "RESPONDIDO":
                    item["pode_dizer_aviso"] = True
            elif pedido["situacao"] == "DIVERGENTE":
                item["detalhe"] = (f"voltou no {pedido['marca']} com dado "
                                   "diferente do cadastro — resolva no pedido")
            else:
                item["estado"] = "AGUARDANDO"
                prazo = pedido.get("prazo")
                item["detalhe"] = ("esperando a contabilidade"
                                   + (f", prazo {prazo:%d/%m/%Y}" if prazo else ""))
                if (pedido.get("dados") or {}).get("retorno_a_conferir"):
                    item["detalhe"] = ("a contabilidade mandou um arquivo que o sistema "
                                       "não reconheceu como a documentação rescisória — "
                                       "abra o e-mail e confira")
                    item["pode_confirmar_rescisao"] = True
                    item["pode_dizer_aviso"] = True
                so_aviso = _aviso_devolvido_em(s, int(pedido["id"]))
                if so_aviso:
                    item["detalhe"] += (f" — em {so_aviso:%d/%m/%Y} ela devolveu só o "
                                        "aviso prévio (está no Arquivo da pessoa)")
                item["atrasado"] = bool(prazo and prazo < hoje)

        elif cod == "ENCAMINHADA":
            if dev is None:
                item["detalhe"] = ("mande para a obra assinar — vai junto a "
                                   "documentação que a contabilidade devolveu")
            else:
                item["estado"] = "FEITO"
                item["detalhe"] = (f"{dev['numero']} aberto para a obra "
                                   f"{dev.get('obra') or ''}".strip())
            item["devolucao"] = dev and {
                "id": dev["id"], "numero": dev["numero"],
                "situacao": dev["situacao"], "cobrancas": dev["cobrancas"],
                "prazo": dev["prazo"].isoformat() if dev.get("prazo") else None}

        elif cod == "ASSINADA":
            if m and m["situacao"] == "FEITO":
                item["estado"] = "FEITO"
                item["detalhe"] = "validada pelo DP"
            elif dev is None:
                item["detalhe"] = "depois de mandar para a obra"
            elif dev["situacao"] in ("ABERTA", "COBRADA"):
                prazo = dev.get("prazo")
                item["estado"] = "AGUARDANDO"
                item["detalhe"] = (
                    f"com a obra ({dev['numero']})"
                    + (f", prazo {prazo:%d/%m/%Y}" if prazo else "")
                    + (f", cobrada {dev['cobrancas']} vez(es)"
                       if dev["cobrancas"] else "")
                    + " — o agente cobra a obra quando o prazo vence")
                item["atrasado"] = bool(prazo and prazo < hoje)
                # Plano B: o papel chegou ao escritório, o DP anexa.
                item["devolucao_aberta_id"] = dev["id"]
            elif dev["situacao"] == "DEVOLVIDA":
                item["detalhe"] = ("chegou pelo portal — confira a análise e "
                                   "valide o recebimento")
                item["a_validar"] = True
                item["analise"] = analisar_devolucao(s, dev)
                item["documento_id"] = dev.get("documento_id")
                item["anexo_id"] = dev.get("anexo_id")

        elif cod == "ASO_DEMISSIONAL":
            item["opcional"] = True
            aso = _devolucao_do_aso(s, sol)
            if aso is None:
                item["detalhe"] = ("vai para a obra junto com a documentação "
                                   "rescisória — a norma pede o exame até 10 "
                                   "dias depois da saída")
            elif aso["situacao"] == "DEVOLVIDA":
                item["estado"] = "FEITO"
                item["detalhe"] = f"chegou pelo portal ({aso['numero']})"
                item["anexo_id"] = aso.get("anexo_id")
            else:
                item["estado"] = "AGUARDANDO"
                item["devolucao_aberta_id"] = aso["id"]
                item["detalhe"] = (f"com a obra ({aso['numero']})"
                                   + (f", prazo {aso['prazo']:%d/%m/%Y}"
                                      if aso.get("prazo") else ""))

        elif cod in ("RESCISAO_PAGA", "MULTA_PAGA"):
            if m and m["situacao"] == "LANCADO" and m.get("titulo_id"):
                st = (m.get("titulo_status") or "").upper()
                item["titulo"] = {"id": m["titulo_id"],
                                  "numero_sp": m.get("numero_sp") or "",
                                  "status": st,
                                  "valor": (float(m["valor_liquido"])
                                            if m.get("valor_liquido") is not None
                                            else None)}
                if st == "PAGO":
                    item["estado"] = "FEITO"
                    item["detalhe"] = f"{m.get('numero_sp')} pago"
                elif st in _TITULO_MORTO:
                    item["detalhe"] = (f"{m.get('numero_sp')} foi "
                                       f"{st.lower()} — ligue o lançamento novo")
                else:
                    item["estado"] = "AGUARDANDO"
                    item["detalhe"] = (f"{m.get('numero_sp')} lançado, esperando "
                                       "o pagamento")
            elif cod == "MULTA_PAGA" and forma in SEM_MULTA:
                item["estado"] = "NAO_SE_APLICA"
                item["detalhe"] = SEM_MULTA[forma]
            else:
                item["detalhe"] = "lance a SP e informe o número aqui"
        if item["estado"] == "FEITO" and not item.get("quando"):
            item["quando"] = _quando(s, sol, cod, m, pedido, dev)
        saida.append(item)

    # O passo OPCIONAL não conta para o "falta" nem para encerrar.
    obrig = [x for x in saida if not x.get("opcional")]
    cumpridos = sum(1 for x in obrig if x["estado"] in ("FEITO", "NAO_SE_APLICA"))
    proximo = next((x for x in obrig
                    if x["estado"] not in ("FEITO", "NAO_SE_APLICA")), None)
    return {"passos": saida, "cumpridos": cumpridos, "total": len(obrig),
            "pode_encerrar": registrado and proximo is None,
            "proximo": proximo["rotulo"] if proximo else "",
            "marcacoes_disponiveis": _tem_tabela(s)}


# ---------------------------------------------------------------------------
# ⚑ O ABANDONO DE EMPREGO (17/12/2026)
#
# Ele: *"nós fizemos aqui um procedimento atual de desligamento de colaborador
# por abandono. E o trâmite é a gente comunicar via Telegrama ou carta (…) via
# Correios, com aviso com AR. 2 vezes. E enviar e-mail ou WhatsApp (…) Nós
# demos início ao procedimento, mas fora do sistema. E eu quero que isso fique
# registrado (…) para entrar dentro das SDPs também."*
#
# O QUE É: a justa causa por abandono (CLT art. 482, "i") só se sustenta com
# PROVA de que a empresa chamou a pessoa de volta e ela não veio. A prova são
# as convocações — e é por isso que elas são passos do pedido, com data, meio,
# código de rastreio e o comprovante arquivado no cadastro da pessoa.
#
# AS REGRAS:
#   · a obra ou o DP abrem o pedido (forma "abandono"), com o último dia em
#     que a pessoa apareceu;
#   · o DP registra cada convocação — a data pode ser do passado, porque o
#     procedimento pode ter começado fora do sistema;
#   · ATENDER (aplicar a justa causa) exige as duas convocações pelos
#     Correios, cada uma COM o comprovante anexado (o print da digital é
#     opcional). A digital pode ser dispensada com motivo (sem telefone nem
#     e-mail). As dos Correios, não: sem elas não há prova;
#   · se a pessoa responder e voltar, o pedido se cancela, como qualquer outro.
# ---------------------------------------------------------------------------
FORMA_ABANDONO = "ABANDONO"
CONVOCACOES = ("CONVOCACAO_1", "CONVOCACAO_2", "CONVOCACAO_DIGITAL")
CONVOCACOES_DOS_CORREIOS = ("CONVOCACAO_1", "CONVOCACAO_2")
MEIOS_DA_CONVOCACAO = {
    "TELEGRAMA": "Telegrama com cópia e AR",
    "CARTA_AR": "Carta registrada com AR",
    "WHATSAPP": "WhatsApp",
    "EMAIL": "E-mail",
}
MEIOS_DOS_CORREIOS = ("TELEGRAMA", "CARTA_AR")
RESULTADOS_DA_CONVOCACAO = {
    "ENVIADA": "Enviada — esperando o AR",
    "ENTREGUE": "Entregue (AR assinado / mensagem recebida)",
    "DEVOLVIDA": "Devolvida / não entregue",
    "SEM_RESPOSTA": "Entregue, sem resposta no prazo",
    "RESPONDEU": "A pessoa respondeu",
}
# A convenção que os tribunais usam para presumir o abandono (Súmula 32 do
# TST, por analogia): 30 dias de ausência. Informação, não trava — há caso
# (a pessoa que avisa que arrumou outro emprego) em que menos basta.
DIAS_DE_AUSENCIA = 30


def e_abandono(dados: dict[str, Any]) -> bool:
    return str((dados or {}).get("forma_desligamento") or "").upper() == FORMA_ABANDONO


def ausente_desde(dados: dict[str, Any]) -> Optional[date]:
    """O último dia em que a pessoa apareceu — o que a obra informou."""
    for k in ("trabalha_ate", "ultimo_dia"):
        v = (dados or {}).get(k)
        if v:
            try:
                from app.apps.erp.core.cadastros.afastamentos import ler_data
                return ler_data(v)
            except Exception:                            # noqa: BLE001
                continue
    return None


def _passo_da_convocacao(sol: dict[str, Any], dados: dict[str, Any],
                         m: Optional[dict], item: dict[str, Any], hoje: date) -> None:
    item["meios"] = [{"valor": k, "rotulo": v} for k, v in MEIOS_DA_CONVOCACAO.items()
                     if (k in MEIOS_DOS_CORREIOS) == (item["codigo"] != "CONVOCACAO_DIGITAL")]
    item["resultados"] = [{"valor": k, "rotulo": v}
                          for k, v in RESULTADOS_DA_CONVOCACAO.items()]
    item["dispensavel"] = item["codigo"] not in CONVOCACOES_DOS_CORREIOS
    if m and m["situacao"] == "NAO_SE_APLICA":
        item["estado"] = "NAO_SE_APLICA"
        item["detalhe"] = "dispensada"
        item["quando"] = _dia(m.get("feito_em"))
        return
    if m and m["situacao"] == "FEITO":
        d = m.get("detalhe") or {}
        item["estado"] = "FEITO"
        item["quando"] = d.get("data") or _dia(m.get("feito_em"))
        item["convocacao"] = d
        partes = [MEIOS_DA_CONVOCACAO.get(d.get("meio") or "", d.get("meio") or "")]
        if d.get("rastreio"):
            partes.append(f"rastreio {d['rastreio']}")
        if d.get("resultado"):
            r = RESULTADOS_DA_CONVOCACAO.get(d["resultado"], d["resultado"])
            partes.append(r[:1].lower() + r[1:])
        if d.get("prazo_retorno"):
            try:
                partes.append(f"prazo para voltar: {date.fromisoformat(d['prazo_retorno']):%d/%m/%Y}")
            except ValueError:
                pass
        item["detalhe"] = " · ".join(x for x in partes if x)
        if d.get("resultado") == "RESPONDEU":
            item["atencao"] = ("a pessoa respondeu — se ela vai voltar, cancele "
                               "este pedido; se não, registre o que ela disse")
        if d.get("anexo_id"):
            item["anexo_id"] = d["anexo_id"]
        return
    if sol.get("situacao") not in ("ABERTA", "EM_ANALISE", EM_ANDAMENTO):
        item["detalhe"] = "não registrada"
        return
    desde = ausente_desde(dados)
    if item["codigo"] == "CONVOCACAO_1":
        item["detalhe"] = "registre a data, o meio, o rastreio e o comprovante"
        if desde:
            dias = (hoje - desde).days
            item["detalhe"] += f" — ausente desde {desde:%d/%m/%Y} ({dias} dia(s))"
    elif item["codigo"] == "CONVOCACAO_2":
        item["detalhe"] = "depois de vencido o prazo da 1ª, sem a pessoa voltar"
    else:
        item["detalhe"] = ("a mensagem por WhatsApp ou e-mail, com o print — "
                           "sem telefone nem e-mail, dispense com o motivo")


def convocacoes_que_faltam(s: Session, sol: dict[str, Any]) -> list[str]:
    """Os rótulos das convocações que impedem aplicar a justa causa. As dos
    Correios têm de estar feitas; a digital, feita ou dispensada."""
    if not e_abandono(sol.get("dados") or {}):
        return []
    if not _tem_tabela(s):
        return ["a atualização do banco (migração 114)"]
    marcas = _marcas(s, int(sol["id"]))
    falta = []
    for p in PASSOS:
        if p["codigo"] not in CONVOCACOES:
            continue
        m = marcas.get(p["codigo"]) or {}
        ok = m.get("situacao") == "FEITO" or (
            m.get("situacao") == "NAO_SE_APLICA"
            and p["codigo"] not in CONVOCACOES_DOS_CORREIOS)
        if not ok:
            falta.append(p["rotulo"])
    return falta


def exigir_convocacoes(s: Session, sol: dict[str, Any]) -> None:
    falta = convocacoes_que_faltam(s, sol)
    if falta:
        raise ErroValidacao(
            "A justa causa por abandono só se aplica depois das convocações — "
            "é a prova, se a pessoa questionar na Justiça. Falta registrar: "
            + "; ".join(falta) + ".")


def convocacoes_para_o_email(s: Session, solicitacao_id: int) -> str:
    """A linha do e-mail da rescisão com as convocações feitas — a
    contabilidade precisa delas para fundamentar a justa causa."""
    sol = s.execute(text("SELECT id, dados FROM dp_solicitacoes WHERE id = :i"),
                    {"i": solicitacao_id}).mappings().first()
    if sol is None or not e_abandono(sol["dados"] or {}) or not _tem_tabela(s):
        return ""
    marcas = _marcas(s, solicitacao_id)
    linhas = []
    for cod in CONVOCACOES:
        m = marcas.get(cod) or {}
        if m.get("situacao") != "FEITO":
            continue
        d = m.get("detalhe") or {}
        quando = d.get("data") or _dia(m.get("feito_em")) or ""
        try:
            quando = date.fromisoformat(quando[:10]).strftime("%d/%m/%Y")
        except ValueError:
            pass
        linhas.append(" ".join(x for x in (
            quando, MEIOS_DA_CONVOCACAO.get(d.get("meio") or "", d.get("meio") or ""),
            f"(rastreio {d['rastreio']})" if d.get("rastreio") else "",
            "— " + RESULTADOS_DA_CONVOCACAO.get(d.get("resultado") or "", "")
            if d.get("resultado") else "") if x))
    return "; ".join(linhas)


def documentos_das_convocacoes(s: Session, solicitacao_id: int) -> list[dict[str, Any]]:
    """Os comprovantes das convocações, para irem anexos ao e-mail da rescisão."""
    if not _tem_tabela(s):
        return []
    marcas = _marcas(s, solicitacao_id)
    saida = []
    for cod in CONVOCACOES:
        d = (marcas.get(cod) or {}).get("detalhe") or {}
        if (marcas.get(cod) or {}).get("situacao") == "FEITO" and d.get("documento_id"):
            saida.append({"documento_id": int(d["documento_id"]),
                          "nome": d.get("nome_arquivo") or f"convocacao_{cod.lower()}"})
    return saida


def registrar_convocacao(s: Session, sol: dict[str, Any], dados: dict[str, Any],
                         usuario: Optional[Usuario], *,
                         arquivo: Optional[tuple[bytes, str]] = None) -> dict[str, Any]:
    """Registra (ou corrige, ou desfaz, ou dispensa) uma convocação.

    `dados`: `passo`, `acao` ∈ {registrar, nao_se_aplica, desfazer}, `data`,
    `meio`, `rastreio`, `resultado`, `prazo_retorno`, `observacao`.
    `arquivo`: (conteúdo, nome) do comprovante — vai para o Arquivo da pessoa.

    Vale ANTES do atendimento (é a prova que o atendimento exige) e durante o
    processo (o AR que volta depois)."""
    from app.apps.erp.core.pessoal_solicitacoes import _evento
    from app.apps.erp.core.cadastros.afastamentos import ler_data

    _exigir_tabela(s)
    if not e_abandono(sol.get("dados") or {}):
        raise ErroValidacao("Convocação só existe no desligamento por abandono.")
    if sol.get("situacao") not in ("ABERTA", "EM_ANALISE", EM_ANDAMENTO):
        raise ErroValidacao(f"{sol.get('numero')} já foi encerrado.")
    passo = str(dados.get("passo") or "").strip().upper()
    meta = next((p for p in PASSOS if p["codigo"] == passo), None)
    if meta is None or passo not in CONVOCACOES:
        raise ErroValidacao("Convocação desconhecida.")
    acao = str(dados.get("acao") or "registrar").strip().lower()
    obs = str(dados.get("observacao") or "").strip()

    if acao == "desfazer":
        s.execute(text("DELETE FROM dp_desligamento_passos "
                       " WHERE solicitacao_id = :s AND passo = :p"),
                  {"s": sol["id"], "p": passo})
        _evento(s, sol["id"], "PASSO_DESFEITO", {"passo": meta["rotulo"]}, usuario)
        return {"passo": passo, "estado": "desfeito"}

    if acao == "nao_se_aplica":
        if passo in CONVOCACOES_DOS_CORREIOS:
            raise ErroValidacao(
                "As duas convocações pelos Correios não se dispensam: são a "
                "prova da justa causa.")
        if len(obs) < 5:
            raise ErroValidacao("Diga por que não houve convocação por WhatsApp "
                                "ou e-mail (ex.: a pessoa não tem nenhum dos dois).")
        _gravar(s, sol["id"], passo, "NAO_SE_APLICA", usuario, observacao=obs)
        _evento(s, sol["id"], "PASSO_DISPENSADO",
                {"passo": meta["rotulo"], "motivo": obs}, usuario)
        return {"passo": passo, "estado": "NAO_SE_APLICA"}

    if acao != "registrar":
        raise ErroValidacao("Ação desconhecida para a convocação.")
    try:
        quando = ler_data(dados.get("data"))
    except Exception:                                    # noqa: BLE001
        quando = None
    if quando is None:
        raise ErroValidacao("Informe a data em que a convocação foi enviada "
                            "(dia/mês/ano).")
    if quando > date.today():
        raise ErroValidacao("A data da convocação não pode ser no futuro — "
                            "registre depois de enviar.")
    desde = ausente_desde(sol.get("dados") or {})
    if desde and quando < desde:
        raise ErroValidacao(
            f"A convocação ({quando:%d/%m/%Y}) é anterior ao último dia em que a "
            f"pessoa trabalhou ({desde:%d/%m/%Y}). Confira as datas.")
    meio = str(dados.get("meio") or "").strip().upper()
    if meio not in MEIOS_DA_CONVOCACAO:
        raise ErroValidacao("Escolha o meio da convocação.")
    if passo in CONVOCACOES_DOS_CORREIOS and meio not in MEIOS_DOS_CORREIOS:
        raise ErroValidacao("Esta convocação é a dos Correios: telegrama ou "
                            "carta com AR.")
    if passo == "CONVOCACAO_DIGITAL" and meio in MEIOS_DOS_CORREIOS:
        raise ErroValidacao("Esta convocação é a digital: WhatsApp ou e-mail.")
    if passo == "CONVOCACAO_2":
        primeira = (_marcas(s, int(sol["id"])).get("CONVOCACAO_1") or {})
        if primeira.get("situacao") != "FEITO":
            raise ErroValidacao("Registre a 1ª convocação antes da 2ª.")
        d1 = (primeira.get("detalhe") or {}).get("data")
        if d1 and quando < date.fromisoformat(d1[:10]):
            raise ErroValidacao("A 2ª convocação não pode ser anterior à 1ª.")
    resultado = str(dados.get("resultado") or "ENVIADA").strip().upper()
    if resultado not in RESULTADOS_DA_CONVOCACAO:
        raise ErroValidacao("Resultado da convocação desconhecido.")
    prazo = None
    if str(dados.get("prazo_retorno") or "").strip():
        try:
            prazo = ler_data(dados.get("prazo_retorno"))
        except Exception:                                # noqa: BLE001
            raise ErroValidacao("Prazo para voltar em formato inválido "
                                "(dia/mês/ano).")
    anterior = ((_marcas(s, int(sol["id"])).get(passo) or {}).get("detalhe") or {})
    detalhe = {"data": quando.isoformat(), "meio": meio,
               "rastreio": str(dados.get("rastreio") or "").strip()[:60],
               "resultado": resultado,
               "prazo_retorno": prazo.isoformat() if prazo else None,
               # o comprovante já anexado não se perde ao corrigir o resto
               "anexo_id": anterior.get("anexo_id"),
               "documento_id": anterior.get("documento_id")}
    if arquivo and arquivo[0]:
        from app.apps.erp.core.arquivo import service as svc_arq
        conteudo, nome = arquivo
        if len(conteudo) > 15 * 1024 * 1024:
            raise ErroValidacao("Arquivo acima de 15 MB — mande uma foto ou um "
                                "PDF menor.")
        if not sol.get("colaborador_id"):
            raise ErroValidacao("O pedido não tem pessoa ligada para guardar o "
                                "comprovante.")
        doc = svc_arq.arquivar(
            s, conteudo, nome or "convocacao", tipo_codigo="DOC-PESSOA-OUTRO",
            colaborador_id=int(sol["colaborador_id"]),
            referencia=f"{sol.get('numero')} — {meta['rotulo']}",
            observacao=f"comprovante da convocação de {quando:%d/%m/%Y} "
                       "(abandono de emprego)",
            usuario=usuario)
        detalhe["anexo_id"] = doc.anexo_id
        detalhe["documento_id"] = doc.id
        detalhe["nome_arquivo"] = nome or "convocacao"
    # ⚑ 17/12/2026 — O COMPROVANTE DOS CORREIOS É OBRIGATÓRIO. Ele: *"o
    # comprovante a gente sempre vai ter, então ele tem que ser arquivado (…)
    # pode colocar como obrigatório esse comprovante do primeiro telegrama, do
    # segundo (…) os prints das mensagens de WhatsApp (…) não precisa ser
    # obrigatório."* Registro sem papel vale pouco se a justa causa for
    # contestada. Ao corrigir (o AR que voltou depois), o já anexado vale.
    if passo in CONVOCACOES_DOS_CORREIOS and not detalhe.get("documento_id"):
        raise ErroValidacao(
            "Anexe o comprovante dos Correios (o recibo do telegrama ou da carta, "
            "ou o AR) — sem ele a convocação não vale como prova.")
    _gravar(s, sol["id"], passo, "FEITO", usuario, observacao=obs, detalhe=detalhe)
    _evento(s, sol["id"], "CONVOCAÇÃO_REGISTRADA",
            {"passo": meta["rotulo"], "data": quando.isoformat(),
             "meio": MEIOS_DA_CONVOCACAO[meio], "rastreio": detalhe["rastreio"],
             "resultado": RESULTADOS_DA_CONVOCACAO[resultado]}, usuario)
    aviso = ""
    if resultado == "RESPONDEU":
        aviso = ("A pessoa respondeu. Se ela vai voltar, cancele este pedido; "
                 "a justa causa não se aplica a quem atendeu a convocação.")
    return {"passo": passo, "estado": "FEITO", "aviso": aviso}


# ---------------------------------------------------------------------------
# Escrever
# ---------------------------------------------------------------------------
def _exigir_em_andamento(sol: dict[str, Any]) -> None:
    if sol.get("situacao") != EM_ANDAMENTO:
        raise ErroValidacao(
            f"{sol.get('numero')} não está em andamento — "
            + ("atenda o pedido primeiro." if sol.get("situacao") in
               ("ABERTA", "EM_ANALISE") else "o processo já foi encerrado."))


def _exigir_tabela(s: Session) -> None:
    if not _tem_tabela(s):
        raise ErroValidacao(
            "Falta aplicar a atualização do banco (migração 114) — peça em "
            "Configurações › Aplicar atualizações do banco.")


def _gravar(s: Session, solicitacao_id: int, passo: str, situacao: str,
            usuario: Optional[Usuario], *, titulo_id: Optional[int] = None,
            observacao: str = "", detalhe: Optional[dict] = None) -> None:
    s.execute(text("""
        INSERT INTO dp_desligamento_passos
               (solicitacao_id, passo, situacao, titulo_id, observacao,
                detalhe, feito_por, feito_em)
        VALUES (:s, :p, :sit, :t, :o, CAST(:d AS jsonb), :u, now())
        ON CONFLICT (solicitacao_id, passo) DO UPDATE
           SET situacao = EXCLUDED.situacao, titulo_id = EXCLUDED.titulo_id,
               observacao = EXCLUDED.observacao, detalhe = EXCLUDED.detalhe,
               feito_por = EXCLUDED.feito_por, feito_em = now()"""),
        {"s": solicitacao_id, "p": passo, "sit": situacao, "t": titulo_id,
         "o": (observacao or "").strip()[:2000] or None,
         "d": json.dumps(detalhe or {}, ensure_ascii=False, default=str),
         "u": usuario.id if usuario else None})


def _passo_seguinte_feito(marcas: dict, dev: Optional[dict]) -> bool:
    """A documentação já foi para a obra (pelo sistema ou marcado à mão), ou já
    voltou assinada — então a contabilidade devolveu, por onde quer que tenha sido."""
    if dev is not None:
        return True
    return any((marcas.get(c) or {}).get("situacao") == "FEITO" for c in ("ENCAMINHADA", "ASSINADA"))


def retorno_por_fora(s: Session, sol: dict[str, Any], usuario: Optional[Usuario],
                     motivo: str) -> bool:
    """Dá o pedido de rescisão à contabilidade como devolvido (sem documento no
    sistema) quando o processo já andou além dele — e a cobrança para. Devolve
    se mudou alguma coisa."""
    from app.apps.erp.core import contabilidade as svc_ct
    pedido = _pedido_a_contabilidade(s, sol)
    if not pedido or pedido["situacao"] not in ("ENVIADO", "COBRADO"):
        return False
    svc_ct.receber(s, int(pedido["id"]), usuario, documento_id=None, lido={},
                   pelo_agente=usuario is None)
    svc_ct._evento(s, int(pedido["id"]), "AVISO",
                   f"retorno recebido por fora do sistema — {motivo}", {}, usuario,
                   usuario is None)
    return True


def marcar(s: Session, sol: dict[str, Any], dados: dict[str, Any],
           usuario: Optional[Usuario]) -> dict[str, Any]:
    """Marca um passo: feito, dispensado, desfeito, ou o lançamento ligado.

    `dados`: `passo`, `acao` ∈ {feito, nao_se_aplica, desfazer, lancamento},
    `observacao` e, para `lancamento`, `numero_sp`.

    ⚑ PASSO LIDO PELO SISTEMA SÓ SE MARCA À MÃO COM MOTIVO. É a porta para o
    que foi feito por fora (o e-mail mandado da caixa pessoal, o pagamento em
    dinheiro) — sem ela o processo travaria; com ela sem motivo, a prova
    perderia o sentido.
    """
    from app.apps.erp.core.pessoal_solicitacoes import _evento

    _exigir_tabela(s)
    _exigir_em_andamento(sol)
    passo = str(dados.get("passo") or "").strip().upper()
    meta = next((p for p in PASSOS if p["codigo"] == passo), None)
    if meta is None or passo in ("REGISTRADO", "CONTINUIDADE") \
            or meta["como"] == "registrar":
        raise ErroValidacao("Este passo não se marca por aqui.")
    acao = str(dados.get("acao") or "").strip().lower()
    obs = str(dados.get("observacao") or "").strip()

    if acao == "desfazer":
        s.execute(text("DELETE FROM dp_desligamento_passos "
                       " WHERE solicitacao_id = :s AND passo = :p"),
                  {"s": sol["id"], "p": passo})
        _evento(s, sol["id"], "PASSO_DESFEITO", {"passo": meta["rotulo"]}, usuario)
        return {"passo": passo, "estado": "desfeito"}

    # ⚑ PEDIDO DE DEMISSÃO SEMPRE TEM A CARTA (25/11/2026). Ele: *"pedido de
    # demissão tem que ter carta de pedido sempre, seja pelo painel, seja
    # anexado."* As duas portas são a carta que a obra anexa ao pedido e o
    # texto que a pessoa assina pelo portal (ou no papel, fotografado, pelo
    # plano B do termo). Dar o passo por feito "por fora", ou dispensá-lo,
    # deixaria a rescisão ir à contabilidade sem a carta — por isso aqui não.
    forma_sol = str((sol.get("dados") or {}).get("forma_desligamento") or "").upper()
    if (passo == "AVISO" and forma_sol == "PEDIDO_COLABORADOR"
            and acao in ("feito", "nao_se_aplica")):
        raise ErroValidacao(
            "Pedido de demissão sempre tem a carta do colaborador. Anexe a "
            "carta ao pedido, ou gere o documento para ele assinar pelo "
            "portal (ou no papel, com a foto da folha assinada).")

    if acao == "nao_se_aplica":
        if len(obs) < 5:
            raise ErroValidacao(
                "Diga por que este passo não se aplica — é a pergunta que "
                "alguém vai fazer quando a rescisão for questionada.")
        _gravar(s, sol["id"], passo, "NAO_SE_APLICA", usuario, observacao=obs)
        _evento(s, sol["id"], "PASSO_DISPENSADO",
                {"passo": meta["rotulo"], "motivo": obs}, usuario)
        return {"passo": passo, "estado": "NAO_SE_APLICA"}

    if acao == "lancamento":
        if meta["como"] != "titulo":
            raise ErroValidacao("Este passo não tem lançamento financeiro.")
        numero = str(dados.get("numero_sp") or "").strip()
        if not numero:
            raise ErroValidacao("Informe o número da SP do lançamento.")
        # ⚑ 10/12/2026 — ele: "a gente informa (…) mas ele não está gravando a
        # informação e a gente não está conseguindo finalizar o procedimento."
        # Duas causas, as duas tratadas aqui:
        #  · o NÚMERO: o ERP guarda "000123"; quem digita "123" ou "SP 123" não
        #    achava. Agora compara pelos dígitos, sem os zeros da frente;
        #  · a SP DE FORA: enquanto o financeiro roda no Pipefy/Omie, a SP da
        #    rescisão pode não existir no ERP. Antes, recusa e fim. Agora a tela
        #    pergunta, e com `externa` o passo fica CUMPRIDO com o número
        #    guardado — o pagamento foi conferido por quem gravou.
        digitos = re.sub(r"\D", "", numero).lstrip("0")
        t = s.execute(text("""
            SELECT id, numero_sp, status::text AS status, colaborador_id
              FROM titulos
             WHERE upper(numero_sp) = upper(:n)
                OR (:d <> '' AND numero_sp ~ '^[^0-9]*[0-9]+$'
                    AND ltrim(regexp_replace(numero_sp, '[^0-9]', '', 'g'), '0') = :d)
             ORDER BY (upper(numero_sp) = upper(:n)) DESC, id DESC
             LIMIT 1"""),
            {"n": numero, "d": digitos}).mappings().first()
        if t is None:
            if str(dados.get("externa") or "").lower() in ("1", "true", "sim"):
                _gravar(s, sol["id"], passo, "FEITO", usuario,
                        observacao=(obs or f"SP {numero} lançada fora do ERP "
                                    "(Pipefy/Omie); pagamento conferido por quem gravou"),
                        detalhe={"numero_sp": numero, "externa": True})
                _evento(s, sol["id"], "LANCAMENTO_LIGADO",
                        {"passo": meta["rotulo"], "numero_sp": numero, "externa": True},
                        usuario)
                return {"passo": passo, "estado": "FEITO",
                        "aviso": f"SP {numero} gravada (fora do ERP). Passo cumprido."}
            raise ErroValidacao(
                f"Não achei o lançamento {numero} no ERP. Confira o número da SP.")
        if t["status"] in _TITULO_MORTO:
            raise ErroValidacao(
                f"O lançamento {t['numero_sp']} está {t['status'].lower()}.")
        # O mesmo lançamento não paga dois passos: a rescisão e a multa são
        # duas obrigações, e ligar a mesma SP às duas faria o processo dizer
        # que pagou as duas com um pagamento só.
        outro = s.execute(text("""
            SELECT passo FROM dp_desligamento_passos
             WHERE titulo_id = :t AND NOT (solicitacao_id = :s AND passo = :p)
             LIMIT 1"""), {"t": t["id"], "s": sol["id"], "p": passo}).first()
        if outro is not None:
            raise ErroValidacao(
                f"O lançamento {t['numero_sp']} já está ligado a outro passo de "
                "desligamento. Rescisão e multa são dois lançamentos.")
        _gravar(s, sol["id"], passo, "LANCADO", usuario, titulo_id=t["id"],
                observacao=obs, detalhe={"numero_sp": t["numero_sp"]})
        _evento(s, sol["id"], "LANCAMENTO_LIGADO",
                {"passo": meta["rotulo"], "numero_sp": t["numero_sp"]}, usuario)
        aviso = ""
        if t["colaborador_id"] and sol.get("colaborador_id") and \
                int(t["colaborador_id"]) != int(sol["colaborador_id"]):
            aviso = (f"Atenção: o lançamento {t['numero_sp']} está em nome de "
                     "outra pessoa.")
        return {"passo": passo, "estado": "LANCADO", "aviso": aviso}

    if acao == "feito":
        if meta["como"] in ("lido", "titulo") and len(obs) < 5:
            raise ErroValidacao(
                "Este passo o sistema confere sozinho. Para marcar à mão, "
                "escreva o que foi feito por fora do sistema.")
        _gravar(s, sol["id"], passo, "FEITO", usuario, observacao=obs)
        _evento(s, sol["id"], "PASSO_FEITO",
                {"passo": meta["rotulo"], "observacao": obs}, usuario)
        if passo in ("ENCAMINHADA", "ASSINADA"):
            # A documentação já está com a obra: a contabilidade devolveu, e não
            # se cobra mais dela (01/12/2026).
            retorno_por_fora(s, sol, usuario, f"o DP marcou “{meta['rotulo']}”: {obs}"[:300])
        return {"passo": passo, "estado": "FEITO"}

    raise ErroValidacao("Ação desconhecida para o passo.")


def mandar_para_assinar(s: Session, sol: dict[str, Any], dados: dict[str, Any],
                        usuario: Optional[Usuario]) -> dict[str, Any]:
    """Abre a pendência para a obra: a documentação vai, e tem de voltar
    assinada pelo portal. O agente cobra quando o prazo vence (rotina de
    cobrança, que já cobra as devoluções atrasadas por WhatsApp).
    """
    from app.apps.erp.core import portal as svc_portal
    from app.apps.erp.core.pessoal_solicitacoes import _evento

    _exigir_em_andamento(sol)
    pedido = _pedido_a_contabilidade(s, sol)
    if _devolucao(s, sol, pedido) is not None:
        raise ErroValidacao("A documentação já foi mandada para a obra.")
    # ⚑ OS ARQUIVOS SÃO ESCOLHIDOS PELO DP (30/11/2026). Ele: *"era para
    # aparecer a lista dos arquivos aqui, eu selecionar o que é para mandar."*
    # Sem escolha (chamada antiga), vale o documento do retorno, como antes.
    from app.apps.erp.core.pessoal_solicitacoes import (
        _documentos_escolhidos, avisar_quem_pediu_que_foi_para_a_obra)
    escolhidos = _documentos_escolhidos(s, sol, dados)
    enviado = escolhidos[0] if escolhidos else None
    if not escolhidos and pedido and "documentos" not in dados:
        enviado = s.execute(text("SELECT documento_id FROM dp_pedidos WHERE id = :i"),
                            {"i": pedido["id"]}).scalar()
    if not enviado and not str(dados.get("sem_arquivo") or ""):
        raise ErroValidacao(
            "Nenhum arquivo marcado — ou a documentação rescisória ainda não voltou "
            "da contabilidade. Marque os arquivos que vão para a obra, ou confirme "
            "que o papel vai por outro caminho.")
    r = svc_portal.abrir_devolucao(s, {
        "colaborador_id": sol["colaborador_id"],
        "obra_id": sol.get("obra_id"),
        "pedido_id": pedido["id"] if pedido else None,
        "solicitacao_id": sol["id"],
        "documentos_enviados": escolhidos,
        "documento_enviado_id": enviado,
        "documento_esperado": DOC_ASSINADA,
        "dias": dados.get("dias") or 5,
        "o_que": (str(dados.get("o_que") or "").strip()
                  or "Imprimir a documentação rescisória, apresentar ao "
                     "colaborador, colher as assinaturas e devolver pelo "
                     "portal.")}, usuario)
    _evento(s, sol["id"], "MANDADA_PARA_ASSINAR",
            {"devolucao": r["numero"], "com_arquivo": bool(enviado),
             "arquivos": len(escolhidos) or (1 if enviado else 0)}, usuario)
    if enviado:
        r["avisou"] = avisar_quem_pediu_que_foi_para_a_obra(
            s, sol["id"], r["numero"], len(escolhidos) or 1)
    # ⚑ O ASO DEMISSIONAL VAI JUNTO, como pendência própria (21/11/2026): a
    # obra devolve pelo portal e o agente cobra como as outras — mas o
    # desligamento não espera por ele.
    if _devolucao_do_aso(s, sol) is None:
        aso = svc_portal.abrir_devolucao(s, {
            "colaborador_id": sol["colaborador_id"],
            "obra_id": sol.get("obra_id"),
            "documento_esperado": "ASO",
            "dias": dados.get("dias") or 5,
            "o_que": ("Exame demissional (ASO): levar a pessoa ao exame — até 10 "
                      "dias depois da saída — e enviar o ASO pelo portal.")},
            usuario)
        _evento(s, sol["id"], "ASO_DEMISSIONAL_PEDIDO", {"devolucao": aso["numero"]},
                usuario)
    return r


def validar_assinada(s: Session, sol: dict[str, Any], dados: dict[str, Any],
                     usuario: Optional[Usuario]) -> dict[str, Any]:
    """O DP valida — ou recusa — a documentação que voltou da obra.

    Recusar devolve a pendência para a obra, com o motivo e prazo novo: o
    arquivo errado continua guardado no cadastro (é história), mas não fecha
    o passo.
    """
    from app.apps.erp.core.pessoal_solicitacoes import _evento

    _exigir_tabela(s)
    _exigir_em_andamento(sol)
    dev = _devolucao(s, sol, _pedido_a_contabilidade(s, sol))
    if dev is None or dev["situacao"] != "DEVOLVIDA":
        raise ErroValidacao("A documentação assinada ainda não voltou da obra.")
    acao = str(dados.get("acao") or "").strip().lower()
    if acao == "validar":
        _gravar(s, sol["id"], "ASSINADA", "FEITO", usuario,
                observacao=str(dados.get("observacao") or ""),
                detalhe={"validada": True, "devolucao": dev["numero"],
                         "documento_id": dev["documento_id"]})
        _evento(s, sol["id"], "ASSINADA_VALIDADA",
                {"devolucao": dev["numero"]}, usuario)
        return {"validada": True}
    if acao == "recusar":
        motivo = str(dados.get("motivo") or "").strip()
        if len(motivo) < 5:
            raise ErroValidacao("Diga o que está errado — a obra precisa saber "
                                "o que corrigir.")
        s.execute(text("""
            UPDATE dp_devolucoes
               SET situacao = 'ABERTA', documento_id = NULL, devolvido_em = NULL,
                   prazo = :p,
                   o_que = o_que || ' — DEVOLVIDO PELO DP: ' || :m
             WHERE id = :d"""),
            {"p": date.today() + timedelta(days=int(dados.get("dias") or 3)),
             "m": motivo[:500], "d": dev["id"]})
        _evento(s, sol["id"], "ASSINADA_RECUSADA",
                {"devolucao": dev["numero"], "motivo": motivo}, usuario)
        from app.apps.erp.core.pessoal_solicitacoes import avisar_quem_pediu_que_voltou
        avisar_quem_pediu_que_voltou(s, int(sol["id"]), dev["numero"], motivo)
        return {"validada": False}
    raise ErroValidacao("Diga se valida ou recusa.")


def confirmar_continuidade(s: Session, sol: dict[str, Any],
                           dados: dict[str, Any],
                           usuario: Optional[Usuario]) -> dict[str, Any]:
    """O DP confirma se a pessoa continua como prestador.

    · "continua"   → o cadastro passa a prestador (`pessoas.passar_a_prestador`);
    · "não"        → desliga como qualquer desligamento (`pessoas.desligar`),
                     com a data de saída que o pedido já tinha.

    ⚑ DÁ PARA DIZER "NÃO" A QUALQUER MOMENTO, e "SIM" só depois do último dia.
    Ele: *"o cara pode dizer que não, ele vai continuar como prestador, mas de
    repente no meio do caminho decidiu-se que ele não continua mais."* Mudar
    para "não" antes da saída é só voltar ao desligamento comum. Já "sim" muda
    o vínculo, e não se muda o vínculo de quem ainda está de carteira.
    """
    from app.apps.erp.core.cadastros import pessoas as svc_pessoas
    from app.apps.erp.core.pessoal_solicitacoes import _evento

    _exigir_tabela(s)
    _exigir_em_andamento(sol)
    pedido = sol.get("dados") or {}
    if not continua(pedido):
        raise ErroValidacao("Este desligamento não disse que a pessoa continua.")
    ja = s.execute(text("""
        SELECT 1 FROM dp_desligamento_passos
         WHERE solicitacao_id = :s AND passo = 'CONTINUIDADE'"""),
        {"s": sol["id"]}).first()
    if ja is not None:
        raise ErroValidacao("A continuidade já foi confirmada neste pedido.")
    cid = sol.get("colaborador_id")
    if not cid:
        raise ErroValidacao("O pedido não tem pessoa ligada.")
    resposta = str(dados.get("continua") or "").strip()
    if resposta not in ("1", "0"):
        raise ErroValidacao("Diga se a pessoa continua ou não.")

    if resposta == "1":
        # ⚑ 02/12/2026: os mínimos para virar prestador, ditos de uma vez (o
        # dono confirmou sem o tipo de contrato e achou que tinha resolvido).
        falta = [r for c, r in (("tipo_contrato", "o tipo de contrato do prestador"),)
                 if not str(dados.get(c) or "").strip()]
        if not str(dados.get("inicio") or "").strip() and inicio_padrao_como_prestador(pedido) is None:
            falta.insert(0, "o primeiro dia como prestador")
        if not (str(dados.get("valor_diaria") or "").strip()
                or str(dados.get("valor_mes") or "").strip()):
            falta.append("o valor da diária ou o valor do mês")
        if falta:
            raise ErroValidacao("Para passar a prestador, preencha " + ", ".join(falta) + ".")
        padrao = inicio_padrao_como_prestador(pedido)
        inicio = dados.get("inicio") or (padrao.isoformat() if padrao else None)
        svc_pessoas.passar_a_prestador(s, int(cid), {
            "data_saida": pedido.get("data_saida"),
            "forma_desligamento": pedido.get("forma_desligamento"),
            "inicio": inicio,
            "tipo_contrato": dados.get("tipo_contrato"),
            "valor_diaria": dados.get("valor_diaria"),
            "valor_mes": dados.get("valor_mes")}, usuario)
        detalhe = {"continua": True, "inicio": str(inicio),
                   "tipo_contrato": dados.get("tipo_contrato")}
        _evento(s, sol["id"], "CONTINUA_COMO_PRESTADOR", detalhe, usuario)
    else:
        motivo = str(dados.get("observacao") or "").strip()
        svc_pessoas.desligar(s, int(cid), {
            "data_saida": pedido.get("data_saida"),
            "forma_desligamento": pedido.get("forma_desligamento"),
            "aviso_previo": pedido.get("aviso_previo"),
            "ultimo_dia": pedido.get("ultimo_dia"),
            "motivo": motivo or "confirmado pelo DP: não continua"}, usuario)
        detalhe = {"continua": False, "motivo": motivo}
        _evento(s, sol["id"], "NAO_CONTINUA", detalhe, usuario)
        # O pedido passa a dizer o que vale, para quem o ler depois — e para
        # as listas que ainda procuram "continua = 1".
        s.execute(text("""
            UPDATE dp_solicitacoes SET dados = dados || CAST(:j AS jsonb)
             WHERE id = :s"""),
            {"s": sol["id"], "j": json.dumps({"continua_prestador": "0",
                                              "continuidade_revista": "1"})})
    _gravar(s, sol["id"], "CONTINUIDADE", "FEITO", usuario,
            observacao=str(dados.get("observacao") or ""), detalhe=detalhe)
    s.flush()
    return detalhe


def encerrar(s: Session, sol: dict[str, Any],
             usuario: Optional[Usuario]) -> None:
    """Fecha o pedido — só com todos os passos cumpridos.

    ⚑ A TRAVA É AQUI, no servidor. A tela esconde o botão enquanto falta algo,
    mas quem decide é esta conferência.
    """
    from app.apps.erp.core.pessoal_solicitacoes import _evento

    _exigir_em_andamento(sol)
    from app.apps.erp.core import contabil_processo
    if contabil_processo.extras_abertos(s, int(sol["id"])):
        raise ErroValidacao("Há uma correção ou um cancelamento esperando a "
                            "ciência da contabilidade neste desligamento.")
    estado = passos(s, sol)
    if not estado["pode_encerrar"]:
        falta = [p["rotulo"] for p in estado["passos"]
                 if p["estado"] not in ("FEITO", "NAO_SE_APLICA")]
        raise ErroValidacao(
            "O desligamento ainda não acabou. Falta: " + "; ".join(falta) + ".")
    s.execute(text("""
        UPDATE dp_solicitacoes SET situacao = 'ATENDIDA', atualizado_em = now()
         WHERE id = :s"""), {"s": sol["id"]})
    _evento(s, sol["id"], "PROCESSO_ENCERRADO",
            {"passos": [{"passo": p["rotulo"], "estado": p["estado"],
                         "detalhe": p["detalhe"]} for p in estado["passos"]]},
            usuario)
    if sol.get("colaborador_id"):
        registrar_evento(s, "colaborador", int(sol["colaborador_id"]),
                         "DESLIGAMENTO_ENCERRADO", {"numero": sol.get("numero")},
                         usuario.id if usuario else None)


# ---------------------------------------------------------------------------
# A fila do que está em andamento — para a tela e para o vigia
# ---------------------------------------------------------------------------
def em_andamento(s: Session, *, limite: int = 200) -> list[dict[str, Any]]:
    """Os desligamentos em andamento, cada um com o próximo passo.

    ⚑ CUSTO: uma consulta para a lista e, por pedido, duas pequenas (as marcas
    e o pedido à contabilidade). Com o volume do DP (dezenas por mês, não
    milhares) é o preço de não manter um "estado" gravado que divergiria do
    que o sistema enxerga.
    """
    linhas = s.execute(text("""
        SELECT d.id, d.numero, d.situacao, d.colaborador_id, d.dados,
               d.criado_em, d.atendido_em, COALESCE(c.nome, d.nome_informado) AS pessoa,
               o.codigo AS obra
          FROM dp_solicitacoes d
          LEFT JOIN colaboradores c ON c.id = d.colaborador_id
          LEFT JOIN obras o ON o.id = d.obra_id
         WHERE d.tipo = 'DESLIGAMENTO' AND d.situacao = :sit
         ORDER BY d.atendido_em NULLS LAST, d.id
         LIMIT :lim"""), {"sit": EM_ANDAMENTO, "lim": limite}).mappings().all()
    saida = []
    for l in linhas:
        estado = passos(s, dict(l))
        atrasado = any(p.get("atrasado") for p in estado["passos"])
        continuidade = next((p for p in estado["passos"]
                             if p["codigo"] == "CONTINUIDADE"), None)
        a_validar = any(p.get("a_validar") for p in estado["passos"])
        saida.append({
            "id": l["id"], "numero": l["numero"], "pessoa": l["pessoa"] or "",
            "colaborador_id": l["colaborador_id"], "obra": l["obra"] or "",
            "cumpridos": estado["cumpridos"], "total": estado["total"],
            "proximo": estado["proximo"], "pode_encerrar": estado["pode_encerrar"],
            "atrasado": atrasado,
            "assinada_a_validar": a_validar,
            "continuidade_a_confirmar": bool(
                continuidade and continuidade["estado"] == "PENDENTE"),
            "dias": ((date.today() - l["atendido_em"].date()).days
                     if l["atendido_em"] else None)})
    return saida
