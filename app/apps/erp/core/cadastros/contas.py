# ============================================================================
# ERP — core/cadastros/contas.py
# As contas bancárias da empresa e as chaves Pix delas.
#
# POR QUE AS CHAVES PIX MORAM AQUI
#
# O dono deu o uso, e ele não é pagar: *"eventualmente a gente precisa
# consultar, e tendo esse cadastro das contas é o local mais fácil da gente
# consultar."* É para COPIAR E MANDAR quando alguém pede os dados da empresa.
#
# Por isso este módulo faz uma coisa que parece boba e é o ponto todo: monta o
# BLOCO DE TEXTO pronto para colar num WhatsApp ou num e-mail. Quem copia campo
# por campo erra um dígito, e dígito errado em dados bancários é dinheiro indo
# para o lugar errado.
# ============================================================================
from __future__ import annotations

import logging
import re
from typing import Any, Optional

from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from app.apps.erp.core.comum.auditoria import ErroValidacao, registrar_evento
from app.apps.erp.db.models.cadastros import (ContaBancaria, ContaChavePix,
                                              Empresa, Usuario)

logger = logging.getLogger(__name__)

TIPOS_PIX = ("CNPJ", "CPF", "EMAIL", "TELEFONE", "ALEATORIA")
ROTULO_PIX = {"CNPJ": "CNPJ", "CPF": "CPF", "EMAIL": "E-mail",
              "TELEFONE": "Telefone", "ALEATORIA": "Chave aleatória"}


def _texto(v: Any) -> str:
    return (str(v).strip() if v is not None else "")


def _formatar_cnpj(bruto: str) -> str:
    d = re.sub(r"\D", "", bruto or "")
    if len(d) != 14:
        return bruto or ""
    return f"{d[:2]}.{d[2:5]}.{d[5:8]}/{d[8:12]}-{d[12:]}"


def validar_chave(tipo: str, chave: str) -> str:
    """Confere o formato e devolve a chave limpa.

    A conferência é de FORMATO, não de existência — o ERP não fala com o banco.
    Ainda assim vale: chave com o número errado de dígitos é o erro que passa
    despercebido e só aparece quando o dinheiro não chega.
    """
    tipo = _texto(tipo).upper()
    if tipo not in TIPOS_PIX:
        raise ErroValidacao(f"Tipo de chave Pix inválido: {tipo}.")
    chave = _texto(chave)
    if not chave:
        raise ErroValidacao("Digite a chave Pix.")

    if tipo in ("CNPJ", "CPF"):
        d = re.sub(r"\D", "", chave)
        esperado = 14 if tipo == "CNPJ" else 11
        if len(d) != esperado:
            raise ErroValidacao(f"{tipo} deve ter {esperado} dígitos — vieram {len(d)}.")
        return d
    if tipo == "TELEFONE":
        d = re.sub(r"\D", "", chave)
        if len(d) not in (10, 11, 12, 13):
            raise ErroValidacao("Telefone com quantidade de dígitos fora do esperado.")
        return f"+55{d[-11:]}" if not chave.startswith("+") else chave
    if tipo == "EMAIL":
        if "@" not in chave or "." not in chave.split("@")[-1]:
            raise ErroValidacao("E-mail inválido para chave Pix.")
        return chave.lower()
    # ALEATORIA: o padrão do Banco Central é um UUID de 36 caracteres
    if len(chave) != 36 or chave.count("-") != 4:
        raise ErroValidacao(
            "Chave aleatória do Pix tem 36 caracteres, no formato "
            "8-4-4-4-12 separado por hífens.")
    return chave.lower()


def acrescentar_pix(s: Session, conta_id: int, *, tipo: str, chave: str,
                    descricao: str = "",
                    usuario: Optional[Usuario] = None) -> ContaChavePix:
    conta = s.get(ContaBancaria, conta_id)
    if conta is None:
        raise ErroValidacao("Conta bancária não encontrada.")
    if (tipos_das_contas(s).get(conta_id) or {}).get("tipo") == TIPO_ACERTO:
        raise ErroValidacao("Conta de acerto com o parceiro não é conta de banco "
                            "e não tem chave Pix.")
    tipo = _texto(tipo).upper()
    limpa = validar_chave(tipo, chave)
    ja = s.scalars(select(ContaChavePix).where(
        ContaChavePix.conta_id == conta_id, ContaChavePix.chave == limpa)).first()
    if ja is not None:
        return ja
    nova = ContaChavePix(conta_id=conta_id, tipo=tipo, chave=limpa,
                         descricao=_texto(descricao) or None)
    s.add(nova)
    s.flush()
    registrar_evento(s, "conta_bancaria", conta_id, "CHAVE_PIX_ACRESCENTADA",
                     {"tipo": tipo}, usuario.id if usuario else None)
    return nova


def remover_pix(s: Session, chave_id: int, usuario: Optional[Usuario] = None) -> None:
    chave = s.get(ContaChavePix, chave_id)
    if chave is None:
        raise ErroValidacao("Chave Pix não encontrada.")
    registrar_evento(s, "conta_bancaria", chave.conta_id, "CHAVE_PIX_REMOVIDA",
                     {"tipo": chave.tipo}, usuario.id if usuario else None)
    s.delete(chave)
    s.flush()


def texto_para_copiar(conta: ContaBancaria, empresa: Optional[Empresa] = None) -> str:
    """O bloco pronto para colar num WhatsApp ou num e-mail.

    É o ponto do módulo. Copiar campo por campo é onde se erra um dígito — e
    dígito errado em dado bancário é dinheiro no lugar errado.
    """
    linhas = []
    if empresa is not None:
        linhas.append(empresa.razao_social)
        linhas.append(f"CNPJ: {_formatar_cnpj(empresa.cnpj)}")
        linhas.append("")
    linhas.append(f"Banco: {conta.banco_codigo} — {conta.descricao}")
    linhas.append(f"Agência: {conta.agencia}")
    linhas.append(f"Conta: {conta.conta}")
    chaves = list(conta.chaves_pix or [])
    if chaves:
        linhas.append("")
        for c in chaves:
            rotulo = ROTULO_PIX.get(c.tipo, c.tipo)
            mostrar = _formatar_cnpj(c.chave) if c.tipo == "CNPJ" else c.chave
            linhas.append(f"Pix ({rotulo}): {mostrar}")
    return "\n".join(linhas)


def _empresa_exigida(s: Session, empresa_id: Any) -> Optional[Empresa]:
    """A empresa dona da conta, conferida de verdade.

    Obrigatória desde 22/09/2026 (migração 080), a pedido do dono: *"associar
    banco a uma empresa"*. Sem ela, as contas de todos os CNPJs apareciam
    misturadas em toda tela que escolhe conta, e nada impedia pagar a despesa
    de um pelo caixa do outro.
    """
    try:
        eid = int(empresa_id or 0)
    except (TypeError, ValueError):
        return None
    return s.get(Empresa, eid) if eid else None


def definir_empresa(s: Session, conta_id: int, empresa_id: Any,
                    usuario: Optional[Usuario] = None) -> ContaBancaria:
    """Marca de quem é uma conta que já existia antes da migração 080.

    As contas antigas nasceram sem empresa e continuam assim de propósito:
    atribuir sozinho a empresa padrão seria adivinhar em cima de dado
    bancário. Quem sabe de quem é cada uma é o dono, e são poucas.
    """
    conta = s.get(ContaBancaria, conta_id)
    if conta is None:
        raise ErroValidacao("Conta bancária não encontrada.")
    empresa = _empresa_exigida(s, empresa_id)
    if empresa is None:
        raise ErroValidacao("Escolha a empresa dona desta conta.")
    antes = conta.empresa_id
    conta.empresa_id = empresa.id
    s.flush()
    registrar_evento(s, "conta_bancaria", conta.id, "EMPRESA_DEFINIDA",
                     {"empresa": empresa.razao_social, "empresa_anterior": antes},
                     usuario.id if usuario else None)
    return conta


# ---------------------------------------------------------------------------
# CONTA DE ACERTO COM O PARCEIRO (migração 149, 14/12/2026)
#
# Não é banco. É o lugar onde se registra o que o PARCEIRO de uma obra pagou
# de contas da BWS (sai dela como pagamento) e o que a BWS devolveu a ele
# (entra nela por transferência). O saldo é o acerto: quanto falta devolver.
#
# Nasceu do diagnóstico da Sicredi LC: no OMIE isso era feito por uma conta
# "Distribuição", sem dono nem regra. O dono decidiu que o passado fica como
# está e que esta conta é para "situações bem específicas" daqui para a frente.
#
# A coluna `tipo` NÃO entra no modelo do ORM de propósito: o código sobe para
# o Render antes de alguém apertar "Aplicar atualizações do banco", e o modelo
# ContaBancaria é lido por meio sistema. Lê-se por SQL, conferindo a coluna.
# ---------------------------------------------------------------------------
TIPO_BANCARIA = "BANCARIA"
TIPO_ACERTO = "ACERTO_PARCEIRO"
_TEM_TIPO: dict[str, bool] = {}


def tem_tipo(s: Session) -> bool:
    """A migração 149 já foi aplicada? (guardado só quando é sim)."""
    if _TEM_TIPO.get("sim"):
        return True
    from sqlalchemy import text
    achou = s.execute(text(
        "SELECT 1 FROM information_schema.columns WHERE table_name = "
        "'contas_bancarias' AND column_name = 'tipo'")).first() is not None
    if achou:
        _TEM_TIPO["sim"] = True
    return achou


def tipos_das_contas(s: Session) -> dict[int, dict[str, Any]]:
    """{conta_id: {"tipo", "parceiro_fornecedor_id"}} — vazio antes da 149."""
    if not tem_tipo(s):
        return {}
    from sqlalchemy import text
    return {r[0]: {"tipo": r[1], "parceiro_fornecedor_id": r[2]}
            for r in s.execute(text(
                "SELECT id, tipo, parceiro_fornecedor_id FROM contas_bancarias"))}


def contas_de_acerto(s: Session) -> set[int]:
    """Os ids das contas de acerto — para as telas que só querem BANCO."""
    return {cid for cid, d in tipos_das_contas(s).items() if d["tipo"] == TIPO_ACERTO}


def _criar_acerto(s: Session, dados: dict[str, Any],
                  usuario: Optional[Usuario]) -> ContaBancaria:
    """A conta de acerto: descrição, empresa e (se houver) o parceiro.

    Banco, agência e conta não existem aqui; o banco exige os três preenchidos,
    então vão marcadores que deixam claro, em qualquer tela antiga que os
    mostre, que não é conta de banco.
    """
    from sqlalchemy import text
    if not tem_tipo(s):
        raise ErroValidacao(
            "A conta de acerto precisa da atualização 149 do banco. Peça a um "
            "administrador para apertar \"Aplicar atualizações do banco\" em "
            "Configurações.")
    descricao = _texto(dados.get("descricao"))
    empresa = _empresa_exigida(s, dados.get("empresa_id"))
    faltando = [rot for valor, rot in (
        (descricao, "a descrição (ex.: Acerto com Fulano)"),
        (empresa, "a empresa")) if not valor]
    if faltando:
        raise ErroValidacao(f"Preencha {', '.join(faltando)}.")
    parceiro_id = None
    if dados.get("parceiro_fornecedor_id"):
        from app.apps.erp.db.models.cadastros import Fornecedor
        try:
            parceiro = s.get(Fornecedor, int(dados["parceiro_fornecedor_id"]))
        except (TypeError, ValueError):
            parceiro = None
        if parceiro is None:
            raise ErroValidacao("Parceiro não encontrado no cadastro de fornecedores.")
        parceiro_id = parceiro.id

    linha = ContaBancaria(descricao=descricao, banco_codigo="ACERTO",
                          agencia="—", conta="—", empresa_id=empresa.id)
    s.add(linha)
    s.flush()
    s.execute(text("UPDATE contas_bancarias SET tipo = :t, "
                   "parceiro_fornecedor_id = :p WHERE id = :i"),
              {"t": TIPO_ACERTO, "p": parceiro_id, "i": linha.id})
    registrar_evento(s, "conta_bancaria", linha.id, "CRIADA",
                     {"descricao": descricao, "tipo": TIPO_ACERTO,
                      "parceiro_fornecedor_id": parceiro_id,
                      "empresa": empresa.razao_social},
                     usuario.id if usuario else None)
    return linha


def criar(s: Session, dados: dict[str, Any],
          usuario: Optional[Usuario] = None) -> ContaBancaria:
    """Cadastra a conta da empresa. Uma chave Pix pode vir junto.

    A chave Pix vinha depois, por um botão à parte, e o formulário mostrava
    menos campos do que a tabela ao lado — foi o que o dono estranhou em
    10/09/2026. Quem cadastra a conta tem a chave na mão naquele momento; pedir
    para voltar depois é o jeito mais fácil de a conta ficar sem chave.
    """
    from app.apps.erp.core.cadastros import bancos

    if _texto(dados.get("tipo")).upper() == TIPO_ACERTO:
        return _criar_acerto(s, dados, usuario)

    descricao = _texto(dados.get("descricao"))
    banco = bancos.normalizar_codigo(dados.get("banco_codigo"))
    agencia = _texto(dados.get("agencia"))
    conta = _texto(dados.get("conta"))
    empresa = _empresa_exigida(s, dados.get("empresa_id"))
    faltando = [rot for valor, rot in (
        (descricao, "a descrição"), (banco, "o banco"),
        (agencia, "a agência"), (conta, "a conta"),
        (empresa, "a empresa dona da conta")) if not valor]
    if faltando:
        raise ErroValidacao(f"Preencha {', '.join(faltando)}.")

    linha = ContaBancaria(descricao=descricao, banco_codigo=banco,
                          agencia=agencia, conta=conta, empresa_id=empresa.id)
    s.add(linha)
    s.flush()
    registrar_evento(s, "conta_bancaria", linha.id, "CRIADA",
                     {"descricao": descricao, "banco": bancos.rotulo(banco, s),
                      "agencia": agencia, "conta": conta,
                      "empresa": empresa.razao_social},
                     usuario.id if usuario else None)

    if _texto(dados.get("pix_chave")):
        acrescentar_pix(s, linha.id, tipo=_texto(dados.get("pix_tipo")),
                        chave=_texto(dados.get("pix_chave")),
                        descricao=_texto(dados.get("pix_descricao")),
                        usuario=usuario)
    return linha


def listar(s: Session, *, empresa_id: Optional[int] = None,
           incluir_inativas: bool = False) -> list[dict[str, Any]]:
    """As contas, opcionalmente só as de uma empresa.

    `empresa_id` FILTRA desde 22/09/2026. Antes ele servia apenas para escolher
    de quem era o cabeçalho do texto para copiar — e a lista vinha inteira, com
    as contas de todos os CNPJs misturadas.
    """
    from app.apps.erp.core.cadastros import bancos

    stmt = (select(ContaBancaria).options(selectinload(ContaBancaria.chaves_pix))
            .order_by(ContaBancaria.descricao))
    if not incluir_inativas:
        stmt = stmt.where(ContaBancaria.ativo.is_(True))
    if empresa_id:
        stmt = stmt.where(ContaBancaria.empresa_id == int(empresa_id))

    tipos = tipos_das_contas(s)
    saida = []
    for c in s.scalars(stmt).all():
        tipo = (tipos.get(c.id) or {}).get("tipo") or TIPO_BANCARIA
        # O CABEÇALHO SAI DA EMPRESA DA CONTA, não da empresa padrão.
        #
        # Este era um defeito de verdade, achado em 22/09/2026 ao ligar a conta
        # à empresa: o bloco "para copiar" trazia SEMPRE a razão social e o
        # CNPJ da empresa padrão, em cima da agência e conta de qualquer uma
        # das contas. Mandar para um cliente o CNPJ de uma empresa com a conta
        # de outra é justamente o erro que este bloco existe para evitar — e
        # ele não aparece na conferência, porque os dois lados estão certos
        # sozinhos.
        empresa = s.get(Empresa, c.empresa_id) if c.empresa_id else None
        saida.append({
            "id": c.id, "descricao": c.descricao,
            "banco_codigo": c.banco_codigo,
            "banco_nome": bancos.nome(c.banco_codigo, s),
            "agencia": c.agencia, "conta": c.conta,
            "ativo": c.ativo is not False,
            "empresa_id": c.empresa_id,
            "empresa_nome": (empresa.nome_fantasia or empresa.razao_social)
                            if empresa else "",
            "chaves_pix": [{"id": k.id, "tipo": k.tipo,
                            "tipo_nome": ROTULO_PIX.get(k.tipo, k.tipo),
                            "chave": (_formatar_cnpj(k.chave) if k.tipo == "CNPJ"
                                      else k.chave),
                            "descricao": k.descricao or ""}
                           for k in (c.chaves_pix or [])],
            "tipo": tipo,
            "parceiro_fornecedor_id": (tipos.get(c.id) or {}).get("parceiro_fornecedor_id"),
            # Conta de acerto não tem dado bancário: nada para copiar e mandar.
            "texto_para_copiar": ("" if tipo == TIPO_ACERTO
                                  else texto_para_copiar(c, empresa)),
        })
    return saida
