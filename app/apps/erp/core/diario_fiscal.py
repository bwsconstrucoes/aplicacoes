# -*- coding: utf-8 -*-
"""
O LINK DO DIÁRIO PARA A FISCALIZAÇÃO — ler o período e escrever a observação.

⚑ O PEDIDO (01/12/2026), com as palavras do dono:

> *"A gente precisa disponibilizar para fiscalização o acesso ao diário para
> eles visualizarem o diário e poderem adicionar os comentários da
> fiscalização (…) de repente a gente gerava um link específico para aquele
> diário, para aquele período daquela obra (…) aquele link ele teria um prazo
> de validade."*

E, decidindo a forma depois de pesar conta contra link:

> *"Era interessante eu acho que só o link mesmo com prazo. Gerar link do
> diário com prazo. Acabou. (…) Vamos só com link; mais código, mais coisa,
> fica muita coisa. Eu quero uma coisa realmente simples. O máximo que ele vai
> colocar é uma informação da fiscalização (…) expira em, por padrão, 15 dias
> da geração do link."*

---------------------------------------------------------------------------
O QUE ESTE ARQUIVO GARANTE, E É SÓ ISSO QUE ELE FAZ
---------------------------------------------------------------------------

**Uma porta estreita.** Quem tem o link alcança:

  · o diário dos dias DAQUELE período, DAQUELA obra, para LER;
  · a observação da fiscalização de cada um desses dias, para ESCREVER.

Nada mais do ERP. Não há sessão, não há usuário, e as rotas públicas que
chamam este módulo não aceitam nenhum outro campo — a conferência é aqui, não
na tela, porque campo escondido se mostra com o navegador.

**O relato da obra ele NÃO toca.** A regra é a de `diario.py`: a obra não
escreve no campo da fiscalização e a fiscalização não reescreve o relato da
obra. É a parte que a obra não controla que dá valor ao documento inteiro.

**O diário FECHADO continua aceitando a observação**, e isso é de propósito —
o dono: *"a gente fecha para a empresa, mas a fiscalização poder ainda colocar
essa informação."* O fechamento é da obra sobre o relato da obra; a
fiscalização costuma visitar depois.

---------------------------------------------------------------------------
⚠️ O QUE O LINK NÃO PROVA, dito sem rodeio
---------------------------------------------------------------------------

Sem código de confirmação, **quem abre é quem tem o endereço** — e endereço se
repassa num grupo de WhatsApp. O dono decidiu assim sabendo, e a alternativa
(código de 6 dígitos, como na assinatura do contrato) está desenhada e pode
ser ligada depois sem refazer nada.

O que segura, enquanto isso, é a atribuição vir de FORA:

  1. o link nasce **nominal** — quem gera diz para QUEM está gerando;
  2. a observação é gravada com esse nome, não com "fiscalização";
  3. ficam registrados quem gerou, quando, quantas aberturas, a última e o
     endereço de internet de cada acesso.

**O token não é guardado.** Só o resumo SHA-256 dele, como na assinatura do
contrato de empreita: quem tiver o banco não tem os links.

⚑ CUSTO: abrir o link é UMA consulta para achar o link e as do período do
diário. Nenhuma ida à internet, nenhuma leitura de planilha.
"""
from __future__ import annotations

import hashlib
import logging
import secrets
from datetime import date, datetime, timedelta, timezone
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.apps.erp.core.comum.auditoria import (
    ErroNaoEncontrado, ErroValidacao, registrar_evento,
)

logger = logging.getLogger(__name__)

# O padrão pedido por ele: 15 dias da geração.
DIAS_PADRAO = 15
# Teto de bom senso: link que vale um ano não é link, é conta sem senha.
DIAS_MAXIMO = 180
# O mesmo teto do relatório impresso — três meses por link.
DIAS_DE_PERIODO = 92


def _resumo(v: str) -> str:
    return hashlib.sha256((v or "").encode()).hexdigest()


def _agora() -> datetime:
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# GERAR — do lado de dentro, por quem tem o diário
# ---------------------------------------------------------------------------
def gerar(s: Session, obra_id: int, de: date, ate: date, *,
          fiscal_nome: str, fiscal_orgao: str = "", dias: Optional[int] = None,
          usuario: Optional[Any] = None) -> dict[str, Any]:
    """Cria o link de um período e devolve o TOKEN — a única vez que ele existe.

    Depois daqui o token não volta: o banco guarda só o resumo. Quem perdeu o
    link gera outro; é mais barato que poder recuperá-lo.
    """
    nome = (fiscal_nome or "").strip()
    if not nome:
        raise ErroValidacao(
            "Diga para quem é o link. O nome vai junto na observação que a "
            "fiscalização escrever — é ele que diz quem falou.")
    if ate < de:
        raise ErroValidacao("A data final é anterior à inicial.")
    if (ate - de).days + 1 > DIAS_DE_PERIODO:
        raise ErroValidacao(
            f"O período passa de {DIAS_DE_PERIODO} dias. Gere um link por "
            f"período menor — é o mesmo limite do diário impresso.")
    quantos = int(dias or DIAS_PADRAO)
    if quantos < 1 or quantos > DIAS_MAXIMO:
        raise ErroValidacao(
            f"O prazo do link vai de 1 a {DIAS_MAXIMO} dias.")

    token = secrets.token_urlsafe(24)
    expira = _agora() + timedelta(days=quantos)
    novo = s.execute(text("""
        INSERT INTO diario_links
            (obra_id, de, ate, token_resumo, fiscal_nome, fiscal_orgao,
             expira_em, criado_por)
        VALUES (:o, :de, :ate, :tok, :nome, :orgao, :exp, :u)
        RETURNING id"""),
        {"o": obra_id, "de": de, "ate": ate, "tok": _resumo(token),
         "nome": nome, "orgao": (fiscal_orgao or "").strip() or None,
         "exp": expira, "u": getattr(usuario, "id", None)}).scalar()
    registrar_evento(s, "diario_link", novo, "GERADO",
                     {"obra_id": obra_id, "de": str(de), "ate": str(ate),
                      "para": nome, "dias": quantos},
                     getattr(usuario, "id", None))
    s.flush()
    return {"id": novo, "token": token, "expira_em": expira.isoformat(),
            "dias": quantos, "fiscal_nome": nome}


def revogar(s: Session, link_id: int, usuario: Optional[Any] = None) -> dict[str, Any]:
    """Mata o link agora. O fiscal saiu do órgão, o link morre junto."""
    linha = s.execute(text(
        "SELECT id, revogado_em FROM diario_links WHERE id = :i"),
        {"i": link_id}).mappings().first()
    if linha is None:
        raise ErroNaoEncontrado("Link não encontrado.")
    if linha["revogado_em"]:
        raise ErroValidacao("Este link já foi revogado.")
    s.execute(text(
        "UPDATE diario_links SET revogado_em = now(), revogado_por = :u "
        " WHERE id = :i"), {"i": link_id, "u": getattr(usuario, "id", None)})
    registrar_evento(s, "diario_link", link_id, "REVOGADO", {},
                     getattr(usuario, "id", None))
    s.flush()
    return {"id": link_id}


def listar_da_obra(s: Session, obra_id: int) -> list[dict[str, Any]]:
    """Os links daquela obra, para quem cuida do diário ver e revogar."""
    linhas = s.execute(text("""
        SELECT l.id, l.de, l.ate, l.fiscal_nome, l.fiscal_orgao,
               l.expira_em, l.revogado_em, l.criado_em, l.aberturas,
               l.ultimo_acesso, u.nome AS criado_por_nome
          FROM diario_links l
          LEFT JOIN usuarios u ON u.id = l.criado_por
         WHERE l.obra_id = :o
         ORDER BY l.criado_em DESC
         LIMIT 200"""), {"o": obra_id}).mappings().all()
    agora = _agora()
    return [{
        "id": l["id"], "de": str(l["de"]), "ate": str(l["ate"]),
        "fiscal_nome": l["fiscal_nome"], "fiscal_orgao": l["fiscal_orgao"] or "",
        "expira_em": l["expira_em"].isoformat() if l["expira_em"] else None,
        # ⚠️ REVOGADO NÃO VENCEU, e a tela mostrava a data errada: um link
        # cancelado hoje exibia "venceu em" com o prazo que ele AINDA teria.
        # São duas datas diferentes e contam histórias diferentes.
        "revogado_em": (l["revogado_em"].isoformat()
                        if l["revogado_em"] else None),
        "criado_em": l["criado_em"].isoformat() if l["criado_em"] else None,
        "criado_por": l["criado_por_nome"] or "",
        "aberturas": l["aberturas"],
        "ultimo_acesso": (l["ultimo_acesso"].isoformat()
                          if l["ultimo_acesso"] else None),
        "situacao": ("revogado" if l["revogado_em"]
                     else "expirado" if l["expira_em"] <= agora
                     else "válido"),
    } for l in linhas]


# ---------------------------------------------------------------------------
# ABRIR — do lado de fora, por quem tem o link
# ---------------------------------------------------------------------------
def _link_valido(s: Session, token: str) -> dict[str, Any]:
    """Acha o link e recusa o que não vale — com recado em português.

    Os três "não" são DIFERENTES de propósito: link errado, link vencido e
    link revogado levam a ações diferentes de quem está do outro lado.
    """
    linha = s.execute(text("""
        SELECT id, obra_id, de, ate, fiscal_nome, fiscal_orgao,
               expira_em, revogado_em
          FROM diario_links WHERE token_resumo = :t"""),
        {"t": _resumo(token)}).mappings().first()
    if linha is None:
        raise ErroNaoEncontrado(
            "Este endereço não corresponde a nenhum diário. Confira se o link "
            "veio inteiro — às vezes ele quebra em duas linhas na mensagem.")
    if linha["revogado_em"]:
        raise ErroValidacao(
            "Este link foi cancelado por quem o enviou. Peça um novo.")
    if linha["expira_em"] <= _agora():
        raise ErroValidacao(
            "Este link venceu. Peça um novo a quem o enviou — ele leva poucos "
            "segundos para ser gerado.")
    return dict(linha)


def registrar_abertura(s: Session, token: str, *, ip: str = "") -> None:
    """Marca que alguém abriu o link: quantas vezes, quando e de onde.

    É o que sobra de rastro num acesso sem login, e por isso é guardado. Mora
    aqui, e não dentro de `dia()`, porque trocar de dia no calendário não é
    uma abertura nova — senão o contador mediria cliques, não visitas.
    """
    link = _link_valido(s, token)
    s.execute(text("""
        UPDATE diario_links
           SET aberturas = aberturas + 1, ultimo_acesso = now(), ultimo_ip = :ip
         WHERE id = :i"""), {"i": link["id"], "ip": (ip or "")[:60] or None})
    s.flush()


def dia(s: Session, token: str, quando: date) -> dict[str, Any]:
    """UM dia, exatamente como a tela do diário o recebe.

    ⚑ POR QUE UM DIA E NÃO O PERÍODO (02/12/2026, e é conserto de desenho).

    A primeira tela do fiscal carregava o período INTEIRO de uma vez, com
    todas as fotos embutidas, porque mostrava tudo empilhado numa página só.
    Medido num mês real com 86 fotos: **427 idas ao banco, 2,35 segundos e
    464 KB** numa tacada — e com foto de celular de verdade seriam megabytes.
    O dono sentiu antes de eu medir: *"está bem lento o carregamento."*

    A tela do diário que já existe nunca teve esse problema porque carrega
    **um dia**. Esta função é o que deixa o fiscal usar a MESMA tela: devolve
    o mesmo que `/erp/api/diario/<obra>?data=`, recortado pelo período do
    link.
    """
    from app.apps.erp.core import diario as svc

    link = _link_valido(s, token)
    if not (link["de"] <= quando <= link["ate"]):
        raise ErroValidacao("Este dia está fora do período do link.")
    return svc.abrir_dia(s, link["obra_id"], quando)


def calendario(s: Session, token: str, ano: int, mes: int) -> dict[str, Any]:
    """O calendário do mês, com os dias de FORA do link marcados.

    O dono: *"com o calendário no sidebar do mesmo jeito, mostrando o período
    que está liberado no link."* É o mesmo calendário da tela do diário; o que
    se acrescenta é dizer quais dias o link alcança — senão o fiscal clica num
    dia de outro mês e leva uma recusa sem entender por quê.
    """
    from app.apps.erp.core import diario as svc

    link = _link_valido(s, token)
    if not 1 <= mes <= 12:
        raise ErroValidacao("Mês inválido.")
    r = svc.calendario(s, link["obra_id"], ano, mes)
    r["liberado_de"] = str(link["de"])
    r["liberado_ate"] = str(link["ate"])
    return r


def cabecalho_do_link(s: Session, token: str) -> dict[str, Any]:
    """O que a tela precisa saber ANTES de pedir qualquer dia.

    A obra, o período liberado, para quem o link foi gerado e até quando ele
    vale. Nada de diário aqui — é o cartão de visita da tela, e custa uma
    consulta.
    """
    from app.apps.erp.core import diario as svc

    link = _link_valido(s, token)
    cab = svc.cabecalho(s, link["obra_id"], link["de"])
    return {
        "obra": {"id": cab["obra_id"], "codigo": cab["codigo"],
                 "nome": cab["nome"], "rotulo": cab["rotulo"],
                 "contrato": cab["contrato"], "objeto": cab["objeto"]},
        "de": str(link["de"]), "ate": str(link["ate"]),
        "fiscal_nome": link["fiscal_nome"],
        "fiscal_orgao": link["fiscal_orgao"] or "",
        "expira_em": link["expira_em"].isoformat(),
        # ⚑ O PRIMEIRO DIA ESCRITO do período, para a tela não abrir num
        # domingo em branco — tela que abre vazia parece quebrada. Uma
        # consulta, e ela evita o fiscal achar que o link veio errado.
        "primeiro_escrito": _primeiro_dia_escrito(s, link),
    }


def _primeiro_dia_escrito(s: Session, link: dict[str, Any]) -> Optional[str]:
    d = s.execute(text(
        "SELECT min(data) FROM diarios_obra "
        " WHERE obra_id = :o AND data BETWEEN :de AND :ate"),
        {"o": link["obra_id"], "de": link["de"], "ate": link["ate"]}).scalar()
    return str(d) if d else None


def foto(s: Session, token: str, anexo_id: int) -> Any:
    """A FOTO do diário, para quem tem o link — e só a dele.

    ⚑ A CONFERÊNCIA É A PARTE QUE IMPORTA, e ela é estreita de propósito: o
    anexo tem de ser uma FOTO DE DIÁRIO (`entidade_tipo`), de um diário DAQUELA
    obra, em um dia DENTRO do período do link. Qualquer das três falhando, é
    "não encontrado" — nunca "sem permissão", que confirmaria a existência do
    número.

    Sem isto, o link seria uma porta para o arquivo inteiro do ERP: bastaria
    trocar o número na barra de endereço. O mesmo motivo pelo qual o endereço
    do Drive nunca sai do servidor.
    """
    from app.apps.erp.core.diario_fotos import TIPO
    from app.apps.erp.core.documentos.armazenamento import conteudo_de, obter

    link = _link_valido(s, token)
    ok = s.execute(text("""
        SELECT 1
          FROM anexos a
          JOIN diarios_obra d ON d.id = a.entidade_id
         WHERE a.id = :a AND a.entidade_tipo = :t
           AND d.obra_id = :o AND d.data BETWEEN :de AND :ate"""),
        {"a": anexo_id, "t": TIPO, "o": link["obra_id"],
         "de": link["de"], "ate": link["ate"]}).scalar()
    if not ok:
        raise ErroNaoEncontrado("Foto não encontrada.")
    anexo = obter(s, anexo_id)
    dados = conteudo_de(s, anexo)
    if not dados:
        raise ErroNaoEncontrado("Foto não encontrada.")
    return dados, (anexo.mime_type or "image/jpeg"), anexo.nome_arquivo


def papel(s: Session, token: str) -> dict[str, Any]:
    """O relatório do período, para a FOLHA IMPRESSA de quem tem o link.

    ⚑ É O MESMO `relatorio` DA CASA, e isso é o ponto: o fiscal imprime
    exatamente o papel que a obra imprime, no modelo que o contrato exige.
    Desenhar uma segunda folha "para o fiscal" criaria dois documentos com o
    mesmo nome, e no dia em que divergissem ninguém saberia qual vale.
    """
    from app.apps.erp.core import diario as svc

    link = _link_valido(s, token)
    return svc.relatorio(s, link["obra_id"], link["de"], link["ate"],
                         so_escritos=True)


def observar(s: Session, token: str, dia: date, texto: str, *,
             ip: str = "") -> dict[str, Any]:
    """A observação da fiscalização, de quem tem o link. E SÓ ELA.

    O dia TEM de estar dentro do período do link — senão o link de março
    comentaria agosto. A conferência é aqui, e não na tela.
    """
    from app.apps.erp.core import diario as svc

    link = _link_valido(s, token)
    if not (link["de"] <= dia <= link["ate"]):
        raise ErroValidacao(
            "Este dia está fora do período do link.")
    quem = link["fiscal_nome"]
    if link["fiscal_orgao"]:
        quem = f"{quem} ({link['fiscal_orgao']})"
    r = svc.observar_como_fiscalizacao(s, link["obra_id"], dia, texto, None,
                                       por=quem)
    s.execute(text(
        "UPDATE diario_links SET ultimo_acesso = now(), ultimo_ip = :ip "
        " WHERE id = :i"), {"i": link["id"], "ip": (ip or "")[:60] or None})
    registrar_evento(s, "diario_link", link["id"], "OBSERVOU",
                     {"data": str(dia), "por": quem, "ip": (ip or "")[:60]},
                     None)
    s.flush()
    return {"ok": True, "data": str(dia), "por": quem, **r}
