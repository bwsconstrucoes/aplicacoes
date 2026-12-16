# ============================================================================
# BWS ERP — db/models/cadastros.py
# Models do módulo de cadastros. Espelham fielmente o schema.sql.
# Models são estrutura; regra de negócio vive no core/.
# ============================================================================
from __future__ import annotations

import enum
from datetime import date, datetime
from decimal import Decimal
from typing import Optional

from sqlalchemy import (
    BigInteger, Boolean, Date, DateTime, Enum, ForeignKey, Index, Integer,
    LargeBinary, Numeric, SmallInteger, Text, func,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.apps.erp.db.database import Base


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------
class TipoPessoa(str, enum.Enum):
    PF = "PF"
    PJ = "PJ"


class RegimeTributario(str, enum.Enum):
    SIMPLES = "SIMPLES"
    LUCRO_PRESUMIDO = "LUCRO_PRESUMIDO"
    LUCRO_REAL = "LUCRO_REAL"
    MEI = "MEI"
    NAO_INFORMADO = "NAO_INFORMADO"


class PerfilUsuario(str, enum.Enum):
    ADMIN = "ADMIN"                          # tudo, inclusive configurações
    DIRETOR_FINANCEIRO = "DIRETOR_FINANCEIRO"  # vê tudo e avaliza qualquer título
    FINANCEIRO = "FINANCEIRO"                # opera o sistema, não configura
    GESTOR_OBRA = "GESTOR_OBRA"              # lança e acompanha TODAS as obras
    SUPERVISOR_OBRA = "SUPERVISOR_OBRA"      # lança e acompanha as obras designadas
    ADMINISTRATIVO_OBRA = "ADMINISTRATIVO_OBRA"   # lança e acompanha o que ele lançou
    DEPARTAMENTO_PESSOAL = "DEPARTAMENTO_PESSOAL"  # revisa despesas com colaboradores
    APROVADOR = "APROVADOR"
    LANCADOR = "LANCADOR"
    CONSULTA = "CONSULTA"
    # Gente de FORA da BWS, associada a uma obra (migração 063). Enxerga TUDO
    # daquela obra e nada do resto da empresa, e só OLHA — nenhuma ação de
    # escrita. Sem obra designada, não vê nada.
    PARCEIRO = "PARCEIRO"


class EscopoVisao(str, enum.Enum):
    """Alcance da visão do operador — configuração por PESSOA, não por cargo.

    Só tem efeito nos perfis que filtram por autoria (ADMINISTRATIVO_OBRA e
    LANCADOR). Quem já enxerga tudo continua enxergando; supervisor mantém a
    regra dele.
    """
    PROPRIOS = "PROPRIOS"                    # só o que a própria pessoa lançou
    OBRAS_DESIGNADAS = "OBRAS_DESIGNADAS"    # tudo das obras associadas a ela


class FormaPagamento(str, enum.Enum):
    BOLETO = "BOLETO"
    PIX = "PIX"
    TED = "TED"
    DEBITO_AUTOMATICO = "DEBITO_AUTOMATICO"
    GUIA = "GUIA"
    DINHEIRO = "DINHEIRO"


class StatusConta(str, enum.Enum):
    PENDENTE = "PENDENTE"
    HOMOLOGADA = "HOMOLOGADA"
    BLOQUEADA = "BLOQUEADA"


class TipoTitulo(str, enum.Enum):
    T1_MATERIAL_NFE = "T1_MATERIAL_NFE"
    T2_SERVICO_NFSE = "T2_SERVICO_NFSE"
    T3_FRETE_CTE = "T3_FRETE_CTE"
    T4_LOCACAO = "T4_LOCACAO"
    T5_EMPREITEIRO = "T5_EMPREITEIRO"
    T6_SERVICO_PF_RPA = "T6_SERVICO_PF_RPA"
    T7_FOLHA_ENCARGOS = "T7_FOLHA_ENCARGOS"
    T8_TRIBUTO_GUIA = "T8_TRIBUTO_GUIA"
    T9_CONCESSIONARIA = "T9_CONCESSIONARIA"
    T10_FUNDO_FIXO = "T10_FUNDO_FIXO"
    T11_ADIANTAMENTO = "T11_ADIANTAMENTO"
    T12_REEMBOLSO = "T12_REEMBOLSO"
    T13_FINANCIAMENTO = "T13_FINANCIAMENTO"
    T14_EXCECAO_SEM_NOTA = "T14_EXCECAO_SEM_NOTA"


def pg_enum(py_enum: type[enum.Enum], nome: str) -> Enum:
    """ENUM do Postgres já criado pelo schema.sql."""
    return Enum(py_enum, name=nome, create_type=False,
                values_callable=lambda e: [m.value for m in e])


# ---------------------------------------------------------------------------
class Perfil(Base):
    """O perfil de acesso, como CADASTRO (migração 065).

    Pedido do dono em 13/09/2026, no modelo do banco dele: *"eu cadastro
    usuários e cadastro perfil. O perfil eu digo: esse perfil tem acesso a
    isso, aquilo e aquilo outro. E o usuário está dentro daquele perfil"*.

    O que o perfil NÃO diz é em quais OBRAS — isso é do cadastro da pessoa,
    porque duas pessoas do mesmo perfil acompanham obras diferentes. Foi a
    diferença que ele apontou para o banco: *"só que tem uma diferença, porque
    tem a questão da obra"*.
    """
    __tablename__ = "perfis"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    nome: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    descricao: Mapped[Optional[str]] = mapped_column(Text)
    # Perfil de sistema é o que nasceu da migração, espelhando um cargo antigo.
    # Pode ser EDITADO à vontade; o que não pode é ser apagado, porque há
    # operador apontando para ele.
    de_sistema: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    ativo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    # ⚑ A PORTA (migração 130): gente de obra entra pelo PORTAL, e não pelas
    # telas de dentro. Decide por onde a pessoa entra, não o que ela pode —
    # isso continua sendo as seções marcadas. Até 27/11/2026 quem decidia isso
    # era o CARGO da pessoa, e o dono mandou tirar: *"o cargo base não deveria
    # influenciar em nada. quem deve mandar é o perfil."*
    entra_pelo_portal: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False)
    criado_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())
    criado_por: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("usuarios.id"))

    secoes: Mapped[list["PerfilSecao"]] = relationship(
        back_populates="perfil", cascade="all, delete-orphan")


class PerfilSecao(Base):
    """O nível de uma seção dentro do perfil: LER ou EDITAR.

    O que NÃO está aqui é NADA — o padrão, e a razão de um perfil recém-criado
    não abrir porta nenhuma. Ver o catálogo em `core/auth/secoes.py`.
    """
    __tablename__ = "perfil_secoes"

    perfil_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("perfis.id", ondelete="CASCADE"), primary_key=True)
    secao: Mapped[str] = mapped_column(Text, primary_key=True)
    nivel: Mapped[str] = mapped_column(Text, nullable=False)

    perfil: Mapped[Perfil] = relationship(back_populates="secoes")


class Usuario(Base):
    __tablename__ = "usuarios"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    nome: Mapped[str] = mapped_column(Text, nullable=False)
    email: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    senha_hash: Mapped[str] = mapped_column(Text, nullable=False)
    perfil: Mapped[PerfilUsuario] = mapped_column(
        pg_enum(PerfilUsuario, "perfil_usuario"), nullable=False,
        default=PerfilUsuario.CONSULTA)
    # Alcance da visão: ver EscopoVisao. Default no mais restritivo, para que
    # esquecer de configurar feche em vez de abrir.
    escopo_visao: Mapped[EscopoVisao] = mapped_column(
        pg_enum(EscopoVisao, "escopo_visao_usuario"), nullable=False,
        default=EscopoVisao.PROPRIOS, server_default="PROPRIOS")
    cpf: Mapped[Optional[str]] = mapped_column(Text)
    telefone: Mapped[Optional[str]] = mapped_column(Text)
    # Teto mensal de gasto com IA desta pessoa, em US$ (migração 064).
    # NULO = SEM LIMITE, e é escolha explícita de quem edita o cadastro — todo
    # mundo que já existia recebeu os 5 dólares na migração.
    #
    # SEM `default` E SEM `server_default` AQUI, de propósito. Com qualquer um
    # dos dois, o SQLAlchemy OMITE a coluna do INSERT quando ela está nula — e
    # aí apagar o campo para dizer "sem limite" gravava 5,00 do mesmo jeito, a
    # escolha da pessoa desfeita em silêncio. Achado por teste em 12/09/2026.
    #
    # Quem decide o padrão é quem CRIA o operador (`core/auth/service.py`), com
    # todas as letras. O `DEFAULT 5.00` continua no banco, para linha criada
    # fora do sistema, mas o ERP não depende dele.
    teto_ia_usd: Mapped[Optional[Decimal]] = mapped_column(Numeric(10, 2))

    # O PERFIL COMO CADASTRO (migração 065). O cargo (`perfil`) continua na
    # tabela e no modelo de propósito: a guarda de permissão roda antes de toda
    # rota e o código sobe ao Render antes de o botão da migração ser apertado
    # — sem o cargo, a janela entre uma coisa e outra derrubaria o ERP.
    perfil_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("perfis.id"))
    # ⚠️ SEM default nenhum, nem no Python nem no banco, e de propósito: NULO
    # aqui quer dizer "ninguém disse", e aí vale o cargo antigo — o mesmo
    # princípio do perfil. Um default FALSE faria o cadastro que ninguém
    # tocou virar "não enxerga nada" em silêncio, e a migração 065 escreve a
    # decisão de todo mundo justamente para que ninguém fique no escuro.
    ve_todas_as_obras: Mapped[Optional[bool]] = mapped_column(Boolean)
    # fundo fixo: alçada de quem gasta, não do sistema
    ff_teto_item: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    ff_teto_prestacao: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    ff_saldo_adiantamento: Mapped[Decimal] = mapped_column(
        Numeric(14, 2), nullable=False, default=0)
    ff_autorizado: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    observacoes: Mapped[Optional[str]] = mapped_column(Text)
    ativo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    atualizado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    def __repr__(self) -> str:  # pragma: no cover
        return f"<Usuario {self.id} {self.email} {self.perfil}>"


class Parametro(Base):
    """Configuração do sistema, uma linha por chave (ex.: teto mensal de IA).

    Não é lugar de credencial — isso continua na Environment do Render. É
    para número e escolha que o ADMIN ajusta pela tela e que não justificam
    uma coluna própria em tabela nenhuma.
    """
    __tablename__ = "parametros"

    chave: Mapped[str] = mapped_column(Text, primary_key=True)
    valor: Mapped[str] = mapped_column(Text, nullable=False, default="")
    atualizado_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())
    atualizado_por: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("usuarios.id"))


class UsuarioPermissao(Base):
    """Exceção de permissão marcada no cadastro de UMA pessoa.

    O cargo (`Usuario.perfil`) é a base e responde por tudo que já existe.
    Aqui ficam só as marcações feitas à mão: `concedida=True` acrescenta uma
    ação que o cargo não dá ("o Pedro também autoriza pedido"); `concedida=False`
    tira uma que o cargo daria ("a Ana não paga"). Sem linha, vale o cargo.

    É o que permite deixar outra pessoa autorizando enquanto o diretor está de
    férias, sem inventar um cargo novo para isso.
    """
    __tablename__ = "usuario_permissoes"

    usuario_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("usuarios.id", ondelete="CASCADE"), primary_key=True)
    acao: Mapped[str] = mapped_column(Text, primary_key=True)
    concedida: Mapped[bool] = mapped_column(Boolean, nullable=False)
    definida_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())
    definida_por: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("usuarios.id"))


class UsuarioObra(Base):
    """Obras que o operador enxerga — e por quais ele RESPONDE.

    Duas coisas diferentes na mesma linha, de propósito:

      - estar ligado à obra é ENXERGAR (é por aqui que o escopo passa);
      - `responsavel` é RESPONDER: é esta pessoa que a conferência mensal dos
        equipamentos cobra, e é a ela que o agente manda mensagem.

    Aceita mais de um responsável por obra — decisão do dono: "se por acaso
    tiverem dois, a gente cadastrar dois, permitir também, os dois recebem".

    Ficam na mesma tabela porque quem responde tem de enxergar. Separar em duas
    faria as duas divergirem, e alguém responderia por obra que não abre.
    """
    __tablename__ = "usuario_obras"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    usuario_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("usuarios.id"), nullable=False)
    obra_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("obras.id"), nullable=False)
    responsavel: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class Alcada(Base):
    __tablename__ = "alcadas"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    categoria_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    obra_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    valor_max: Mapped[Decimal] = mapped_column(Numeric(14, 2), nullable=False)
    perfil_minimo: Mapped[PerfilUsuario] = mapped_column(
        pg_enum(PerfilUsuario, "perfil_usuario"), nullable=False)
    ativo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class FornecedorPorte(str, enum.Enum):
    """Onde o fornecedor está na cadeia. Quanto mais perto da fábrica, melhor
    o preço — é o que o comprador usa para escolher quem cotar."""
    FABRICA = "FABRICA"
    REP_FABRICA = "REP_FABRICA"
    DISTRIBUIDOR = "DISTRIBUIDOR"
    LOCAL = "LOCAL"
    HOMECENTER = "HOMECENTER"


class Fornecedor(Base):
    __tablename__ = "fornecedores"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    tipo_pessoa: Mapped[TipoPessoa] = mapped_column(pg_enum(TipoPessoa, "tipo_pessoa"), nullable=False)
    cnpj_cpf: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    razao_social: Mapped[str] = mapped_column(Text, nullable=False)
    nome_fantasia: Mapped[Optional[str]] = mapped_column(Text)
    regime_tributario: Mapped[RegimeTributario] = mapped_column(
        pg_enum(RegimeTributario, "regime_tributario"), nullable=False,
        default=RegimeTributario.NAO_INFORMADO)
    cnae_principal: Mapped[Optional[str]] = mapped_column(Text)
    email: Mapped[Optional[str]] = mapped_column(Text)
    telefone: Mapped[Optional[str]] = mapped_column(Text)
    municipio: Mapped[Optional[str]] = mapped_column(Text)
    uf: Mapped[Optional[str]] = mapped_column(Text)
    # Endereço completo (migração 056). Entrou porque a declaração que vai para
    # a prefeitura exige o endereço de QUEM RECEBE o serviço — município e UF
    # bastavam para pagar, não para emitir. Serve também de local de entrega
    # em Suprimentos. A consulta de CNPJ preenche sozinha.
    cep: Mapped[Optional[str]] = mapped_column(Text)
    logradouro: Mapped[Optional[str]] = mapped_column(Text)
    numero: Mapped[Optional[str]] = mapped_column(Text)
    complemento: Mapped[Optional[str]] = mapped_column(Text)
    bairro: Mapped[Optional[str]] = mapped_column(Text)
    codigo_ibge: Mapped[Optional[str]] = mapped_column(Text)
    situacao_rfb: Mapped[Optional[str]] = mapped_column(Text)
    # O nome OFICIAL, quando diferente do cadastrado (migração 078). É o que
    # permite filtrar "nome diferente da Receita" e adotar o oficial com um
    # clique — antes isso morria no relatório do trabalho em lote.
    razao_social_rfb: Mapped[Optional[str]] = mapped_column(Text)
    # ATÉ ONDE ELE VENDE (migração 079). `regioes_atuacao` continua guardando o
    # que a pessoa escreveu; estes três é que o disparo automático cruza com o
    # município da obra.
    abrangencia: Mapped[str] = mapped_column(Text, nullable=False,
                                             default="NAO_INFORMADA",
                                             server_default="NAO_INFORMADA")
    ufs_atendidas: Mapped[list[str]] = mapped_column(
        ARRAY(Text), nullable=False, default=list, server_default="{}")
    municipios_atendidos: Mapped[list[str]] = mapped_column(
        ARRAY(Text), nullable=False, default=list, server_default="{}")
    situacao_rfb_em: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    data_abertura: Mapped[Optional[date]] = mapped_column(Date)
    codigo_omie: Mapped[Optional[int]] = mapped_column(BigInteger, unique=True)
    observacoes: Mapped[Optional[str]] = mapped_column(Text)
    e_cliente: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    e_fornecedor: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    ativo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    atualizado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    # Suprimentos (migração 033). Região e canal são LISTAS porque na prática
    # já são: um fornecedor atende "CE, RMF" e aceita cotação por e-mail e por
    # WhatsApp ao mesmo tempo.
    porte: Mapped[Optional[FornecedorPorte]] = mapped_column(
        pg_enum(FornecedorPorte, "fornecedor_porte"))
    regioes_atuacao: Mapped[list[str]] = mapped_column(
        ARRAY(Text), nullable=False, default=list, server_default="{}")
    canais_cotacao: Mapped[list[str]] = mapped_column(
        ARRAY(Text), nullable=False, default=lambda: ["EMAIL"], server_default="{EMAIL}")
    # Entra na sugestão do disparo automático (migração 075). Nasce LIGADO:
    # desligar é decisão de quem conhece o fornecedor, e nascer desligado faria
    # o disparo começar vazio sem ninguém entender por quê.
    cotacao_automatica: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default="true")

    contas: Mapped[list["FornecedorConta"]] = relationship(
        back_populates="fornecedor", order_by="FornecedorConta.id")
    contatos: Mapped[list["FornecedorContato"]] = relationship(
        order_by="FornecedorContato.id", cascade="all, delete-orphan")

    def __repr__(self) -> str:  # pragma: no cover
        return f"<Fornecedor {self.id} {self.cnpj_cpf} {self.razao_social!r}>"


class FornecedorConta(Base):
    __tablename__ = "fornecedor_contas"
    __table_args__ = (Index("idx_fornecedor_contas_forn", "fornecedor_id", "status"),)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    fornecedor_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("fornecedores.id"), nullable=False)
    forma: Mapped[FormaPagamento] = mapped_column(pg_enum(FormaPagamento, "forma_pagamento"), nullable=False)
    pix_tipo: Mapped[Optional[str]] = mapped_column(Text)
    pix_chave: Mapped[Optional[str]] = mapped_column(Text)
    banco_codigo: Mapped[Optional[str]] = mapped_column(Text)
    agencia: Mapped[Optional[str]] = mapped_column(Text)
    conta: Mapped[Optional[str]] = mapped_column(Text)
    conta_digito: Mapped[Optional[str]] = mapped_column(Text)
    titular_nome: Mapped[Optional[str]] = mapped_column(Text)
    titular_doc: Mapped[Optional[str]] = mapped_column(Text)
    status: Mapped[StatusConta] = mapped_column(
        pg_enum(StatusConta, "status_conta"), nullable=False, default=StatusConta.PENDENTE)
    homologada_por: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("usuarios.id"))
    homologada_em: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    motivo_bloqueio: Mapped[Optional[str]] = mapped_column(Text)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    fornecedor: Mapped[Fornecedor] = relationship(back_populates="contas")


class Projeto(Base):
    """Um conjunto de obras que se olha junto (migração 066).

    Pedido do dono em 13/09/2026: *"com projetos eu faço uma associação de
    algumas obras e coloco todas dentro do projeto (…) tudo que eu for
    visualizar em relação a elas — relatórios, resultados, custos — eu poder
    visualizar o projeto, ou seja, o somatório daquelas obras"*.

    Obra sem projeto continua sendo o caso comum: o projeto é opcional.
    """
    __tablename__ = "projetos"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    codigo: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    nome: Mapped[str] = mapped_column(Text, nullable=False)
    descricao: Mapped[Optional[str]] = mapped_column(Text)
    # Opcional: há projeto que atravessa empresas do grupo.
    empresa_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("empresas.id"))
    ativo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    criado_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())
    criado_por: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("usuarios.id"))


class UsuarioProjeto(Base):
    """O alcance do operador dito no nível do PROJETO (migração 066).

    Quem tem o projeto alcança as obras dele — inclusive as que forem
    penduradas no projeto DEPOIS. É a razão de o conjunto ser resolvido na
    consulta, e não copiado para `usuario_obras` no momento da marcação.
    """
    __tablename__ = "usuario_projetos"

    usuario_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("usuarios.id", ondelete="CASCADE"), primary_key=True)
    projeto_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("projetos.id", ondelete="CASCADE"), primary_key=True)


class UsuarioEmpresa(Base):
    """O alcance do operador dito no nível da EMPRESA (migração 066).

    Alcança todas as obras daquele CNPJ, inclusive as que nascerem depois.
    """
    __tablename__ = "usuario_empresas"

    usuario_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("usuarios.id", ondelete="CASCADE"), primary_key=True)
    empresa_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("empresas.id", ondelete="CASCADE"), primary_key=True)


class Obra(Base):
    __tablename__ = "obras"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    codigo: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    nome: Mapped[str] = mapped_column(Text, nullable=False)
    cno: Mapped[Optional[str]] = mapped_column(Text)
    municipio: Mapped[Optional[str]] = mapped_column(Text)
    uf: Mapped[Optional[str]] = mapped_column(Text)
    endereco: Mapped[Optional[str]] = mapped_column(Text)
    codigo_omie_depto: Mapped[Optional[str]] = mapped_column(Text, unique=True)
    # ⚑ COMO A CONTABILIDADE CHAMA ESTA OBRA (migração 104, 16/11/2026). Ele:
    # *"nós vamos continuar com a nossa nomenclatura e a contabilidade tem a
    # dela também, que também é importante. A gente manter as duas."*
    #
    # O ERP chama a obra de "094"; a contabilidade, de "164.01". A ficha de
    # registro do Fortes traz o número DELES, e é por esta coluna que a
    # importação das fichas acha de que obra a ficha fala.
    #
    # NÃO é única de propósito: planilha em construção tem repetição e branco.
    # A importação avisa quando dois se repetem; recusar tudo por isso seria
    # trocar um problema de cadastro por um de importação.
    centro_custo_contabil: Mapped[Optional[str]] = mapped_column(Text)
    ref_sheets: Mapped[Optional[str]] = mapped_column(Text)
    objeto: Mapped[Optional[str]] = mapped_column(Text)
    cliente: Mapped[Optional[str]] = mapped_column(Text)
    cnpj_cliente: Mapped[Optional[str]] = mapped_column(Text)
    contrato: Mapped[Optional[str]] = mapped_column(Text)
    valor_contrato: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    aliquota_iss: Mapped[Optional[Decimal]] = mapped_column(Numeric(5, 2))
    tributacao: Mapped[Optional[str]] = mapped_column(Text)
    data_inicio: Mapped[Optional[date]] = mapped_column(Date)
    data_termino: Mapped[Optional[date]] = mapped_column(Date)
    orgao_resumido: Mapped[Optional[str]] = mapped_column(Text)
    # O CONTRATANTE NO PAPEL DO DIÁRIO — migração 093. A unidade é a linha
    # abaixo do nome do órgão ("SECRETARIA DE OBRAS E DEFESA CIVIL"), e a logo
    # é a do órgão, que entra no cabeçalho junto com a da empresa. Ficam na
    # obra e não num cadastro de órgãos porque o modelo é cláusula DO
    # CONTRATO: a mesma prefeitura pode exigir papéis diferentes em dois
    # contratos.
    contratante_unidade: Mapped[Optional[str]] = mapped_column(Text)
    contratante_logo: Mapped[Optional[bytes]] = mapped_column(LargeBinary)
    contratante_logo_mime: Mapped[Optional[str]] = mapped_column(Text)
    # Qual dos modelos de diário este contrato exige (ver core/diario.py).
    # Nulo = o nosso, o mais amplo.
    diario_modelo: Mapped[Optional[str]] = mapped_column(Text)
    ref_pipefy: Mapped[Optional[str]] = mapped_column(Text)
    # endereço completo (serve de local de entrega nas compras)
    cep: Mapped[Optional[str]] = mapped_column(Text)
    bairro: Mapped[Optional[str]] = mapped_column(Text)
    numero_endereco: Mapped[Optional[str]] = mapped_column(Text)
    complemento: Mapped[Optional[str]] = mapped_column(Text)
    codigo_ibge: Mapped[Optional[str]] = mapped_column(Text)
    # A empresa (CNPJ) que executa esta obra — migração 038. Opcional porque
    # as obras que já existem nasceram antes do cadastro de empresas; o
    # disparo da cotação é que exige.
    empresa_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("empresas.id"))
    # O projeto que agrupa esta obra — migração 066. Opcional, e o comum é não
    # ter: projeto existe para somar um punhado de obras que se olha junto.
    projeto_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("projetos.id"))
    # ⚑ QUEM ASSINA PELA CONTRATADA. O nome vem da migração 009; o título, o
    # conselho e o registro, da 137 (08/12/2026). `crea_obra` (009) guardava
    # conselho e número juntos em texto livre e continua existindo para não
    # perder o que já estava digitado — mas a folha lê os três de baixo.
    responsavel_tecnico: Mapped[Optional[str]] = mapped_column(Text)
    rt_titulo: Mapped[Optional[str]] = mapped_column(Text)
    rt_conselho: Mapped[Optional[str]] = mapped_column(Text)
    rt_registro: Mapped[Optional[str]] = mapped_column(Text)
    # A quarta linha do carimbo (138): livre e opcional. Em branco, o carimbo
    # sai com três linhas — nome, título, "Conselho - Registro".
    rt_linha_extra: Mapped[Optional[str]] = mapped_column(Text)
    # A ART/RRT é da OBRA, não da pessoa — por isso não tem par do lado da
    # fiscalização e fica fora dos quatro campos de quem assina.
    art_rrt: Mapped[Optional[str]] = mapped_column(Text)
    # ⚑ QUEM FISCALIZA, do lado do CONTRATANTE — os MESMOS quatro campos da
    # contratada, e é regra dele (08/12/2026): *"não tem sentido tratar o
    # mesmo assunto com campos diferentes (…) somente Profissional, Título,
    # Conselho e Registro."* O `fiscal_rnp` (136) não é mais preenchido pela
    # tela: o RNP virou uma opção de conselho. A coluna fica para não apagar
    # o que já estava lá.
    engenheiro_fiscal: Mapped[Optional[str]] = mapped_column(Text)
    fiscal_titulo: Mapped[Optional[str]] = mapped_column(Text)
    fiscal_conselho: Mapped[Optional[str]] = mapped_column(Text)
    fiscal_registro: Mapped[Optional[str]] = mapped_column(Text)
    fiscal_linha_extra: Mapped[Optional[str]] = mapped_column(Text)
    fiscal_rnp: Mapped[Optional[str]] = mapped_column(Text)
    # contrato
    vigencia_inicio: Mapped[Optional[date]] = mapped_column(Date)
    vigencia_fim: Mapped[Optional[date]] = mapped_column(Date)
    prazo_execucao_dias: Mapped[Optional[int]] = mapped_column(Integer)
    data_base_orcamento: Mapped[Optional[date]] = mapped_column(Date)
    indice_reajuste: Mapped[Optional[str]] = mapped_column(Text)
    conta_recebimento_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("contas_bancarias.id"))
    ordem_servico: Mapped[Optional[str]] = mapped_column(Text)
    data_ordem_servico: Mapped[Optional[date]] = mapped_column(Date)
    # tributação da nota
    aliquota_iss_pct: Mapped[Optional[Decimal]] = mapped_column(Numeric(6, 4))
    iss_retido: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    aceita_deducao_material: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    pct_servico_iss: Mapped[Optional[Decimal]] = mapped_column(Numeric(6, 2))
    pct_servico_inss: Mapped[Optional[Decimal]] = mapped_column(Numeric(6, 2))
    inss_retido: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    federais_retidos: Mapped[list[str]] = mapped_column(ARRAY(Text), nullable=False, default=list)
    regime_obra: Mapped[Optional[str]] = mapped_column(Text)
    observacoes_fiscais: Mapped[Optional[str]] = mapped_column(Text)
    fase: Mapped[str] = mapped_column(Text, nullable=False, default="CRIACAO")
    fase_desde: Mapped[Optional[date]] = mapped_column(Date)
    seguro_garantia: Mapped[Optional[str]] = mapped_column(Text)
    seguro_vigencia_fim: Mapped[Optional[date]] = mapped_column(Date)
    caucao_pct: Mapped[Optional[Decimal]] = mapped_column(Numeric(6, 2))
    retencao_contratual_pct: Mapped[Optional[Decimal]] = mapped_column(Numeric(6, 2))
    crea_obra: Mapped[Optional[str]] = mapped_column(Text)
    cei_obra: Mapped[Optional[str]] = mapped_column(Text)
    observacoes: Mapped[Optional[str]] = mapped_column(Text)
    conta_bancaria_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("contas_bancarias.id"))
    latitude: Mapped[Optional[Decimal]] = mapped_column(Numeric(10, 6))
    longitude: Mapped[Optional[Decimal]] = mapped_column(Numeric(10, 6))
    data_conclusao: Mapped[Optional[date]] = mapped_column(Date)
    data_recebimento_provisorio: Mapped[Optional[date]] = mapped_column(Date)
    data_recebimento_definitivo: Mapped[Optional[date]] = mapped_column(Date)
    status: Mapped[str] = mapped_column(Text, nullable=False, default="ATIVA")
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    atualizado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    def __repr__(self) -> str:  # pragma: no cover
        return f"<Obra {self.codigo} {self.nome!r}>"


class ObraFase(Base):
    """Histórico de fases da obra — o acompanhamento que hoje vive no pipe."""
    __tablename__ = "obra_fases"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    obra_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("obras.id"), nullable=False)
    fase: Mapped[str] = mapped_column(Text, nullable=False)
    observacao: Mapped[Optional[str]] = mapped_column(Text)
    usuario_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("usuarios.id"))
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class Categoria(Base):
    __tablename__ = "categorias"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    codigo: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    descricao: Mapped[str] = mapped_column(Text, nullable=False)
    categoria_pai_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("categorias.id"))
    codigo_omie: Mapped[Optional[str]] = mapped_column(Text, unique=True)
    tipos_permitidos: Mapped[list[str]] = mapped_column(
        ARRAY(pg_enum(TipoTitulo, "tipo_titulo")), nullable=False, default=list)
    natureza: Mapped[str] = mapped_column(Text, nullable=False, default="RESULTADO")
    grupo_codigo: Mapped[Optional[str]] = mapped_column(Text)
    grupo_nome: Mapped[Optional[str]] = mapped_column(Text)
    subgrupo_codigo: Mapped[Optional[str]] = mapped_column(Text)
    subgrupo_nome: Mapped[Optional[str]] = mapped_column(Text)
    descricao_uso: Mapped[Optional[str]] = mapped_column(Text)
    substituida_por_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("categorias.id"))
    ordem: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    personalizada: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    dedutivel_padrao: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    # Conta que ABATE o custo em vez de somar (devolução, estorno, reembolso).
    # Entra nos relatórios com sinal negativo — ver migração 058.
    redutora: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    credito_pis_cofins: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    conta_contabil: Mapped[Optional[str]] = mapped_column(Text)
    ativo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    atualizado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    def __repr__(self) -> str:  # pragma: no cover
        return f"<Categoria {self.codigo} {self.descricao!r}>"


class Contrato(Base):
    __tablename__ = "contratos"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    fornecedor_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("fornecedores.id"), nullable=False)
    obra_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("obras.id"))
    tipo: Mapped[str] = mapped_column(Text, nullable=False)
    objeto: Mapped[str] = mapped_column(Text, nullable=False)
    valor_total: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    valor_parcela: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    indice_reajuste: Mapped[Optional[str]] = mapped_column(Text)
    dia_vencimento: Mapped[Optional[int]] = mapped_column(SmallInteger)
    vigencia_inicio: Mapped[date] = mapped_column(Date, nullable=False)
    vigencia_fim: Mapped[Optional[date]] = mapped_column(Date)
    retencao_contratual_pct: Mapped[Optional[Decimal]] = mapped_column(Numeric(5, 2), default=0)
    arquivo_anexo_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    status: Mapped[str] = mapped_column(Text, nullable=False, default="VIGENTE")
    # Reajuste (migração 050). A data-base é CAMPO porque muda por contrato:
    # pode ser a do orçamento ou a da proposta da licitação, e fixar uma das
    # duas no código erraria metade dos contratos com cara de certo.
    data_base: Mapped[Optional[date]] = mapped_column(Date)
    data_base_origem: Mapped[Optional[str]] = mapped_column(Text)
    reajuste_meses: Mapped[Optional[int]] = mapped_column(Integer)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class ContaBancaria(Base):
    __tablename__ = "contas_bancarias"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    descricao: Mapped[str] = mapped_column(Text, nullable=False)
    # A EMPRESA DONA DA CONTA (migração 080). Nulo só nas contas anteriores a
    # ela — a tela cobra e lista o que falta. É o que permite conferir, na
    # hora de pagar, se a conta escolhida é da mesma empresa do título.
    empresa_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("empresas.id"))
    banco_codigo: Mapped[str] = mapped_column(Text, nullable=False)
    agencia: Mapped[str] = mapped_column(Text, nullable=False)
    conta: Mapped[str] = mapped_column(Text, nullable=False)
    codigo_omie: Mapped[Optional[int]] = mapped_column(BigInteger, unique=True)
    ativo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    chaves_pix: Mapped[list["ContaChavePix"]] = relationship(
        back_populates="conta", cascade="all, delete-orphan",
        order_by="ContaChavePix.id")


class ContaChavePix(Base):
    """Uma chave Pix da conta (migração 047).

    Existe pelo uso que o dono descreveu: *"eventualmente a gente precisa
    consultar, e tendo esse cadastro das contas é o local mais fácil"*. Não é
    para pagar por aqui — é para COPIAR E MANDAR quando pedem os dados da
    empresa. Por isso são várias por conta: CNPJ, e-mail, telefone, aleatória.
    """
    __tablename__ = "conta_chaves_pix"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    conta_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("contas_bancarias.id", ondelete="CASCADE"), nullable=False)
    tipo: Mapped[str] = mapped_column(Text, nullable=False)
    chave: Mapped[str] = mapped_column(Text, nullable=False)
    descricao: Mapped[Optional[str]] = mapped_column(Text)
    criado_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())

    conta: Mapped[ContaBancaria] = relationship(back_populates="chaves_pix")


class ObraAditivo(Base):
    """Aditivo de valor e/ou prazo. O valor do contrato vigente é o original
    mais a soma dos aditivos — o histórico de cada alteração fica preservado."""
    __tablename__ = "obra_aditivos"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    obra_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("obras.id"), nullable=False)
    numero: Mapped[str] = mapped_column(Text, nullable=False)
    tipo: Mapped[str] = mapped_column(Text, nullable=False)
    # ⚑ O LÍQUIDO (acréscimo + reajuste - supressão). É ele que soma no valor
    # vigente do contrato, em cinco lugares — por isso continua existindo
    # depois da migração 142, que separou as PARTES.
    valor: Mapped[Decimal] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    # ⚠️ UM ADITIVO PODE TER DE TUDO AO MESMO TEMPO (migração 142, 09/12/2026).
    # Ele: *"um único aditivo ele pode ter acréscimo, pode ter supressão, pode
    # ter vigência, execução."* As três são sempre POSITIVAS; quem subtrai é
    # a conta do líquido.
    valor_acrescimo: Mapped[Decimal] = mapped_column(
        Numeric(14, 2), nullable=False, default=0)
    valor_supressao: Mapped[Decimal] = mapped_column(
        Numeric(14, 2), nullable=False, default=0)
    valor_reajuste: Mapped[Decimal] = mapped_column(
        Numeric(14, 2), nullable=False, default=0)
    # ⚠️ PRAZO DE VIGÊNCIA E PRAZO DE EXECUÇÃO SÃO COISAS DIFERENTES, e a
    # distinção entrou na migração 140 (08/12/2026). Vigência é até quando o
    # CONTRATO vale; execução é até quando se TRABALHA — e é a execução que o
    # DIÁRIO DE OBRA usa para contar "dia 234 de 361" e quantos faltam.
    dias: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    nova_vigencia_fim: Mapped[Optional[date]] = mapped_column(Date)
    dias_execucao: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    nova_data_termino: Mapped[Optional[date]] = mapped_column(Date)
    data_assinatura: Mapped[Optional[date]] = mapped_column(Date)
    objeto: Mapped[Optional[str]] = mapped_column(Text)
    anexo_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    criado_por: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("usuarios.id"))
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class UsuarioCategoria(Base):
    """Contas do plano liberadas para o operador. Lista vazia = todas."""
    __tablename__ = "usuario_categorias"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    usuario_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("usuarios.id"), nullable=False)
    categoria_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("categorias.id"), nullable=False)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class InsumoCategoria(Base):
    """Categoria de suprimentos — distinta da conta do plano financeiro."""
    __tablename__ = "insumo_categorias"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    codigo: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    nome: Mapped[str] = mapped_column(Text, nullable=False)
    ativo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)


class Insumo(Base):
    """Cadastro único de insumos, base para suprimentos e locação.

    O mesmo item pode ser comprado ou locado: a marca `locavel` é o que faz
    ele aparecer na lista de locação, sem precisar de uma segunda base.
    Carrega as duas categorias: a de suprimento e a conta do plano financeiro.
    """
    __tablename__ = "insumos"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    codigo: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    descricao: Mapped[str] = mapped_column(Text, nullable=False)
    categoria_insumo_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("insumo_categorias.id"))
    categoria_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("categorias.id"))
    unidade: Mapped[Optional[str]] = mapped_column(Text)
    locavel: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    valor_referencia_compra: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    valor_referencia_locacao: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    ativo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    categoria_insumo: Mapped[Optional[InsumoCategoria]] = relationship()


# ---------------------------------------------------------------------------
# Suprimentos — cadastros (migração 033). A especificação está em
# app/apps/erp/SUPRIMENTOS.md.
# ---------------------------------------------------------------------------
class StatusSolicitacaoInsumo(str, enum.Enum):
    PENDENTE = "PENDENTE"
    CADASTRADO = "CADASTRADO"
    RECUSADO = "RECUSADO"


class UnidadeCompra(Base):
    """Unidade em que se compra: unidade, metro, saco, vara, carrada…"""
    __tablename__ = "unidades_compra"

    codigo: Mapped[str] = mapped_column(Text, primary_key=True)
    descricao: Mapped[str] = mapped_column(Text, nullable=False)
    ordem: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    ativo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)


class CondicaoPagamento(Base):
    """Como se paga, guardado como REGRA e não como texto.

    Duas informações dão conta dos 121 arranjos que a planilha tinha: quanto
    entra na hora (`entrada_percentual`) e em quantos dias vencem as demais
    parcelas (`dias`). "30% + 28/56" é entrada 30 e dias [28, 56]; "6x
    parcelas" é entrada 0 e dias [30, 60, …, 180]. Quem gera as parcelas a
    partir disso é `core/suprimentos/pagamento.py`.
    """
    __tablename__ = "condicoes_pagamento"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    nome: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    entrada_percentual: Mapped[Decimal] = mapped_column(
        Numeric(5, 2), nullable=False, default=0)
    dias: Mapped[list[int]] = mapped_column(ARRAY(Integer), nullable=False, default=list)
    ordem: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    ativo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class FornecedorCategoria(Base):
    """O que este fornecedor vende. Sem isso, cotar cimento manda e-mail para
    quem vende cabo elétrico — e o fornecedor para de responder."""
    __tablename__ = "fornecedor_categorias"

    fornecedor_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("fornecedores.id", ondelete="CASCADE"), primary_key=True)
    categoria_insumo_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("insumo_categorias.id", ondelete="CASCADE"), primary_key=True)


class FornecedorContato(Base):
    """O cotador: a pessoa que responde pelo fornecedor.

    São vários por fornecedor, com função diferente, e o mapa de cotação
    precisa registrar qual deles mandou cada proposta.
    """
    __tablename__ = "fornecedor_contatos"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    fornecedor_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("fornecedores.id", ondelete="CASCADE"), nullable=False)
    nome: Mapped[str] = mapped_column(Text, nullable=False)
    funcao: Mapped[Optional[str]] = mapped_column(Text)
    email: Mapped[Optional[str]] = mapped_column(Text)
    telefone: Mapped[Optional[str]] = mapped_column(Text)
    # DO QUE ELE TRATA (migração 075). É o campo que diferencia dois vendedores
    # do mesmo fornecedor — "atende o interior", "só linha elétrica" — e sem
    # ele o cadastro empurrava a pessoa a criar a empresa de novo só para
    # guardar o segundo contato. Foi essa a origem de boa parte dos 126 CNPJs
    # repetidos da planilha da BWS.
    observacao: Mapped[Optional[str]] = mapped_column(Text)
    recebe_cotacao: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    ativo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class InsumoSolicitacao(Base):
    """Pedido para cadastrar um insumo que ainda não existe.

    Cadastro aberto a todos produz duplicidade e nomenclatura inconsistente —
    e aí os relatórios param de significar coisa alguma. Quem precisa pede;
    quem responde por suprimentos decide o nome, a categoria e a conta.
    """
    __tablename__ = "insumo_solicitacoes"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    descricao: Mapped[str] = mapped_column(Text, nullable=False)
    justificativa: Mapped[Optional[str]] = mapped_column(Text)
    unidade: Mapped[Optional[str]] = mapped_column(Text, ForeignKey("unidades_compra.codigo"))
    solicitante_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("usuarios.id"), nullable=False)
    obra_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("obras.id"))
    status: Mapped[StatusSolicitacaoInsumo] = mapped_column(
        pg_enum(StatusSolicitacaoInsumo, "status_solicitacao_insumo"),
        nullable=False, default=StatusSolicitacaoInsumo.PENDENTE)
    insumo_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("insumos.id"))
    motivo: Mapped[Optional[str]] = mapped_column(Text)
    decidido_por: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("usuarios.id"))
    decidido_em: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    avisado_em: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class PrioridadeSolicitacao(str, enum.Enum):
    """A empresa nem sempre consegue comprar tudo. A prioridade é o que permite
    ao comprador focar no que, se atrasar, para a obra."""
    ALTA = "ALTA"
    MEDIA = "MEDIA"
    NORMAL = "NORMAL"


class StatusItemSuprimento(str, enum.Enum):
    """As 15 situações que a planilha usa hoje. O acompanhamento é POR ITEM:
    os itens de uma mesma solicitação seguem caminhos diferentes."""
    SOLICITACAO = "SOLICITACAO"
    SALA_TECNICA = "SALA_TECNICA"
    COTACAO = "COTACAO"
    ANALISE_PROPOSTAS = "ANALISE_PROPOSTAS"
    AUTORIZACAO = "AUTORIZACAO"
    PEDIDO_EMITIDO = "PEDIDO_EMITIDO"
    ALMOXARIFADO = "ALMOXARIFADO"
    AGUARDANDO_COLETA = "AGUARDANDO_COLETA"
    AGUARDANDO_ENTREGA = "AGUARDANDO_ENTREGA"
    EM_TRANSITO = "EM_TRANSITO"
    ENTREGUE = "ENTREGUE"
    RECEBIDO = "RECEBIDO"
    PENDENCIA = "PENDENCIA"
    CANCELADO = "CANCELADO"
    SUSPENSO = "SUSPENSO"


class SuprimentoSolicitacao(Base):
    """O pedido de material feito pela obra ou pela sala técnica.

    O `titulo` é texto livre ("armadura da fundação") e é o que torna a
    solicitação localizável depois — é por ele que se procura.
    """
    __tablename__ = "suprimento_solicitacoes"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    numero: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    titulo: Mapped[str] = mapped_column(Text, nullable=False)
    previsao_entrega: Mapped[Optional[date]] = mapped_column(Date)
    prioridade: Mapped[PrioridadeSolicitacao] = mapped_column(
        pg_enum(PrioridadeSolicitacao, "prioridade_solicitacao"),
        nullable=False, default=PrioridadeSolicitacao.NORMAL)
    observacoes: Mapped[Optional[str]] = mapped_column(Text)
    solicitante_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("usuarios.id"), nullable=False)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    itens: Mapped[list["SuprimentoItem"]] = relationship(
        back_populates="solicitacao", order_by="SuprimentoItem.numero",
        cascade="all, delete-orphan")


class SuprimentoItem(Base):
    """Uma linha da solicitação: insumo, especificação, quantidade e OBRA.

    A obra é do item, não da solicitação — uma mesma solicitação pode pedir
    material para obras diferentes, e o relatório ao fornecedor separa por
    endereço de entrega.

    `especificacao` é texto livre e não é enfeite: o catálogo guarda "Tarucel
    p/ Junta de Dilatação" e a especificação guarda "6mm". Sem ela, o catálogo
    precisaria de uma entrada para cada variação.
    """
    __tablename__ = "suprimento_itens"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    solicitacao_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("suprimento_solicitacoes.id", ondelete="CASCADE"),
        nullable=False)
    numero: Mapped[int] = mapped_column(Integer, nullable=False)
    insumo_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("insumos.id"), nullable=False)
    especificacao: Mapped[Optional[str]] = mapped_column(Text)
    quantidade: Mapped[Decimal] = mapped_column(Numeric(14, 3), nullable=False)
    quantidade_recebida: Mapped[Decimal] = mapped_column(
        Numeric(14, 3), nullable=False, default=0)
    unidade: Mapped[str] = mapped_column(
        Text, ForeignKey("unidades_compra.codigo"), nullable=False)
    obra_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("obras.id"), nullable=False)
    status: Mapped[StatusItemSuprimento] = mapped_column(
        pg_enum(StatusItemSuprimento, "status_item_suprimento"),
        nullable=False, default=StatusItemSuprimento.SOLICITACAO)
    observacoes: Mapped[Optional[str]] = mapped_column(Text)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    # A LIBERAÇÃO DA ENGENHARIA (migração 124). Vazio = item antigo ou
    # regularização: vale como liberado. PENDENTE = o comprador vê, mas não
    # cota nem compra enquanto alguém da engenharia não der o ok.
    liberacao: Mapped[Optional[str]] = mapped_column(Text)
    liberado_por: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("usuarios.id"))
    liberado_em: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))

    solicitacao: Mapped[SuprimentoSolicitacao] = relationship(back_populates="itens")

    @property
    def saldo(self) -> Decimal:
        """O que falta chegar. É isto que a pendência é: saldo do próprio item,
        e não um registro novo em outra tabela."""
        return (self.quantidade or Decimal(0)) - (self.quantidade_recebida or Decimal(0))


class StatusCotacao(str, enum.Enum):
    ABERTA = "ABERTA"
    FECHADA = "FECHADA"
    CANCELADA = "CANCELADA"


class ModoEntrega(str, enum.Enum):
    """Quem leva o material: o fornecedor entrega ou a obra coleta. Muda a
    logística e às vezes é o que decide a compra."""
    ENTREGA = "ENTREGA"
    COLETA = "COLETA"


class OrigemPreco(str, enum.Enum):
    """Como o preço entrou no mapa. HERDADO precisa aparecer na tela: comprar
    com base num preço de três meses atrás sem perceber é o risco."""
    DIGITADO = "DIGITADO"
    IA = "IA"
    HERDADO = "HERDADO"


class TipoPreco(str, enum.Enum):
    """COTADO é o que o fornecedor ofereceu; COMPRADO é o que a empresa aceitou
    pagar. O comprado vale mais ao julgar se um preço novo está bom."""
    COTADO = "COTADO"
    COMPRADO = "COMPRADO"


class Cotacao(Base):
    """A rodada de cotação. Dela nasce o mapa."""
    __tablename__ = "cotacoes"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    numero: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    titulo: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[StatusCotacao] = mapped_column(
        pg_enum(StatusCotacao, "status_cotacao"), nullable=False,
        default=StatusCotacao.ABERTA)
    observacoes: Mapped[Optional[str]] = mapped_column(Text)
    criado_por: Mapped[int] = mapped_column(BigInteger, ForeignKey("usuarios.id"), nullable=False)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class CotacaoItem(Base):
    """A linha do mapa: o item da solicitação que está sendo cotado."""
    __tablename__ = "cotacao_itens"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    cotacao_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("cotacoes.id", ondelete="CASCADE"), nullable=False)
    suprimento_item_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("suprimento_itens.id"), nullable=False)
    numero: Mapped[int] = mapped_column(Integer, nullable=False)


class CotacaoFornecedor(Base):
    """A coluna do mapa: o fornecedor e as condições que ele ofereceu.

    Forma de pagamento, frete, desconto e modo de entrega vivem aqui porque
    todos mudam o preço final — comparar só o preço unitário engana.
    """
    __tablename__ = "cotacao_fornecedores"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    cotacao_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("cotacoes.id", ondelete="CASCADE"), nullable=False)
    fornecedor_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("fornecedores.id"), nullable=False)
    contato_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("fornecedor_contatos.id"))
    # Quem recebe ESTA cotação neste fornecedor (migração 075). Vazio = todos
    # os contatos marcados para receber, que é o comportamento de antes.
    contatos_ids: Mapped[list[int]] = mapped_column(
        ARRAY(BigInteger), nullable=False, default=list, server_default="{}")
    condicao_pagamento_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("condicoes_pagamento.id"))
    entrega: Mapped[Optional[ModoEntrega]] = mapped_column(
        pg_enum(ModoEntrega, "modo_entrega"))
    frete: Mapped[Decimal] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    desconto: Mapped[Decimal] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    acrescimo_percentual: Mapped[Decimal] = mapped_column(
        Numeric(6, 3), nullable=False, default=0)
    respondido_em: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    respondido_por: Mapped[Optional[str]] = mapped_column(Text)
    # Por onde a resposta chegou (migração 076). É a nuance do WhatsApp: o
    # fornecedor respondeu, o comprador ainda não digitou os preços, e cobrar
    # de novo seria cobrar quem já respondeu.
    respondido_canal: Mapped[Optional[str]] = mapped_column(Text)
    cobrado_em: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    cobrancas: Mapped[int] = mapped_column(Integer, nullable=False, default=0,
                                           server_default="0")
    # Respondeu que NÃO vai cotar. Não é falta de resposta, e medir as duas
    # juntas diria que um fornecedor atencioso é relapso.
    sem_interesse: Mapped[bool] = mapped_column(Boolean, nullable=False,
                                                default=False, server_default="false")
    motivo_sem_interesse: Mapped[Optional[str]] = mapped_column(Text)
    # Lidos da proposta junto com os preços (migração 076): mudam a decisão
    # tanto quanto o preço e antes se perdiam no corpo do e-mail.
    prazo_entrega_dias: Mapped[Optional[int]] = mapped_column(Integer)
    validade_proposta: Mapped[Optional[date]] = mapped_column(Date)
    anexo_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("anexos.id"))
    ordem: Mapped[int] = mapped_column(Integer, nullable=False, default=0)


class CotacaoPreco(Base):
    """O preço de um item para um fornecedor — uma célula do mapa."""
    __tablename__ = "cotacao_precos"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    cotacao_fornecedor_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("cotacao_fornecedores.id", ondelete="CASCADE"),
        nullable=False)
    cotacao_item_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("cotacao_itens.id", ondelete="CASCADE"), nullable=False)
    preco_unitario: Mapped[Decimal] = mapped_column(Numeric(14, 4), nullable=False)
    observacao: Mapped[Optional[str]] = mapped_column(Text)
    origem: Mapped[OrigemPreco] = mapped_column(
        pg_enum(OrigemPreco, "origem_preco"), nullable=False, default=OrigemPreco.DIGITADO)
    herdado_de_cotacao_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("cotacoes.id"))
    registrado_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())


class PrecoHistorico(Base):
    """O banco de preços: tudo que já foi cotado e comprado.

    É o que responde "este preço está bom?" na hora de fechar, sem depender da
    memória de ninguém — e é de onde sai o preço herdado de uma cotação
    anterior.
    """
    __tablename__ = "precos_historico"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    insumo_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("insumos.id"), nullable=False)
    especificacao: Mapped[Optional[str]] = mapped_column(Text)
    unidade: Mapped[Optional[str]] = mapped_column(Text, ForeignKey("unidades_compra.codigo"))
    preco_unitario: Mapped[Decimal] = mapped_column(Numeric(14, 4), nullable=False)
    quantidade: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 3))
    fornecedor_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("fornecedores.id"))
    obra_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("obras.id"))
    condicao_pagamento_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("condicoes_pagamento.id"))
    tipo: Mapped[TipoPreco] = mapped_column(pg_enum(TipoPreco, "tipo_preco"), nullable=False)
    cotacao_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("cotacoes.id"))
    data: Mapped[date] = mapped_column(Date, nullable=False, default=date.today)
    # O HISTÓRICO ANTIGO, vindo da planilha (migração 077). `chave_externa` é
    # única: reimportar o mesmo arquivo não dobra o banco de preços.
    chave_externa: Mapped[Optional[str]] = mapped_column(Text)
    origem: Mapped[str] = mapped_column(Text, nullable=False, default="SISTEMA",
                                        server_default="SISTEMA")
    comprador_nome: Mapped[Optional[str]] = mapped_column(Text)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class StatusPedidoCompra(str, enum.Enum):
    AGUARDANDO_AUTORIZACAO = "AGUARDANDO_AUTORIZACAO"
    AUTORIZADO = "AUTORIZADO"
    RECUSADO = "RECUSADO"
    CANCELADO = "CANCELADO"


class PedidoCompra(Base):
    """O pedido fechado com um fornecedor.

    Nasce de duas formas — do mapa (e aí quem autoriza vê as alternativas que o
    comprador tinha) ou direto, sem mapa — e as duas vão para a mesma fila de
    autorização. Nasce SEM autorização: o comprador não compra sozinho.
    """
    __tablename__ = "pedidos_compra"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    numero: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    cotacao_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("cotacoes.id"))
    fornecedor_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("fornecedores.id"), nullable=False)
    contato_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("fornecedor_contatos.id"))
    condicao_pagamento_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("condicoes_pagamento.id"))
    entrega: Mapped[Optional[ModoEntrega]] = mapped_column(pg_enum(ModoEntrega, "modo_entrega"))
    frete: Mapped[Decimal] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    desconto: Mapped[Decimal] = mapped_column(Numeric(14, 2), nullable=False, default=0)
    previsao_entrega: Mapped[Optional[date]] = mapped_column(Date)
    antecipado: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    codigo_barras: Mapped[Optional[str]] = mapped_column(Text)
    observacoes: Mapped[Optional[str]] = mapped_column(Text)
    status: Mapped[StatusPedidoCompra] = mapped_column(
        pg_enum(StatusPedidoCompra, "status_pedido_compra"), nullable=False,
        default=StatusPedidoCompra.AGUARDANDO_AUTORIZACAO)
    motivo: Mapped[Optional[str]] = mapped_column(Text)
    criado_por: Mapped[int] = mapped_column(BigInteger, ForeignKey("usuarios.id"), nullable=False)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    autorizado_por: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("usuarios.id"))
    # Por que foi comprado sem cotação (migração 124). Interno: quem autoriza
    # lê; o fornecedor não.
    justificativa_sem_cotacao: Mapped[Optional[str]] = mapped_column(Text)
    autorizado_em: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))


class PedidoItem(Base):
    """A linha do pedido, com o preço que foi fechado."""
    __tablename__ = "pedido_itens"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    pedido_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("pedidos_compra.id", ondelete="CASCADE"), nullable=False)
    suprimento_item_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("suprimento_itens.id"), nullable=False)
    numero: Mapped[int] = mapped_column(Integer, nullable=False)
    quantidade: Mapped[Decimal] = mapped_column(Numeric(14, 3), nullable=False)
    preco_unitario: Mapped[Decimal] = mapped_column(Numeric(14, 4), nullable=False)


class PedidoItemReserva(Base):
    """A garantia, no banco, de que um item não entra em dois pedidos vivos.

    A chave primária é a regra: o item entra aqui quando o pedido nasce e sai
    quando o pedido é recusado ou cancelado.
    """
    __tablename__ = "pedido_item_reserva"

    suprimento_item_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("suprimento_itens.id", ondelete="CASCADE"),
        primary_key=True)
    pedido_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("pedidos_compra.id", ondelete="CASCADE"), nullable=False)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class PedidoEntrega(Base):
    """O material da obra X, NESTE pedido, desce em outro lugar (migração 120).

    Uma linha aqui é a EXCEÇÃO — a sede, um depósito. Sem linha, vale a regra:
    o endereço da obra. O endereço fica por extenso porque o pedido é documento
    mandado ao fornecedor e não pode mudar sozinho depois.
    """
    __tablename__ = "pedido_entregas"

    pedido_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("pedidos_compra.id", ondelete="CASCADE"),
        primary_key=True)
    obra_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("obras.id"), primary_key=True)
    tipo: Mapped[str] = mapped_column(Text, nullable=False)
    rotulo: Mapped[str] = mapped_column(Text, nullable=False)
    endereco: Mapped[str] = mapped_column(Text, nullable=False)
    definido_por: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("usuarios.id"))
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class PedidoTitulo(Base):
    """Este título é deste pedido de compra (migração 121).

    Nasce quando a conta a pagar é lançada A PARTIR do recebimento do
    material — o caminho que a obra usa. É o que deixa o coordenador ver o
    pagamento sem depender de alguém vincular a nota na tela de Notas.
    """
    __tablename__ = "pedido_titulos"

    titulo_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("titulos.id", ondelete="CASCADE"), primary_key=True)
    pedido_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("pedidos_compra.id", ondelete="CASCADE"), nullable=False)
    recebimento_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("recebimentos.id", ondelete="SET NULL"))
    criado_por: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("usuarios.id"))
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class PrevisaoPagamento(Base):
    """A obrigação que nasce com a autorização do pedido.

    Não é título: vira título quando a nota fiscal chegar. Guardar separado
    deixa claro o que já é dívida documentada e o que ainda é compromisso.
    """
    __tablename__ = "previsoes_pagamento"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    pedido_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("pedidos_compra.id", ondelete="CASCADE"), nullable=False)
    numero: Mapped[int] = mapped_column(Integer, nullable=False)
    vencimento: Mapped[date] = mapped_column(Date, nullable=False)
    valor: Mapped[Decimal] = mapped_column(Numeric(14, 2), nullable=False)
    entrada: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    titulo_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("titulos.id"))
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class Recebimento(Base):
    """O que chegou na obra, conferido por quem está lá.

    Um pedido pode ter vários recebimentos: o material vem em partes, e cada
    chegada é um registro com a sua nota e a sua data.
    """
    __tablename__ = "recebimentos"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    pedido_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("pedidos_compra.id"), nullable=False)
    obra_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("obras.id"))
    data: Mapped[date] = mapped_column(Date, nullable=False, default=date.today)
    nota_numero: Mapped[Optional[str]] = mapped_column(Text)
    anexo_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("anexos.id"))
    observacoes: Mapped[Optional[str]] = mapped_column(Text)
    recebido_por: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("usuarios.id"), nullable=False)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class RecebimentoItem(Base):
    """Quanto de cada item do pedido chegou nesta remessa."""
    __tablename__ = "recebimento_itens"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    recebimento_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("recebimentos.id", ondelete="CASCADE"), nullable=False)
    pedido_item_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("pedido_itens.id"), nullable=False)
    quantidade: Mapped[Decimal] = mapped_column(Numeric(14, 3), nullable=False)


# ⚑ A `Funcao` DEIXOU DE EXISTIR na migração 105 (16/11/2026), e isto fica
# escrito porque a palavra continua aparecendo no banco e em consultas antigas.
#
# Havia DUAS tabelas respondendo "o que a pessoa faz": `funcoes` (nome +
# diária) e `cargos` (nome + CBO, riscos, EPIs, convenção). Dava para alguém
# ser "Pedreiro" na função e "Servente" no cargo sem ninguém notar. O dono
# fechou: *"vamos chamar só de cargo e acabou."*
#
# O `Cargo` abaixo ganhou `valor_diaria`, que era a única coisa que só a
# função tinha. No banco, `funcoes` virou uma VISÃO sobre `cargos` e
# `colaboradores.funcao_id` virou cópia automática de `cargo_id` — assim as
# quatro consultas do ponto e a do portal continuam valendo palavra por
# palavra, sem ninguém precisar mexer em aparelho homologado.


# ---------------------------------------------------------------------------
# CARGO, CONVENÇÃO COLETIVA E O PISO (migração 085)
#
# Separados porque a planilha do Pipefy os juntava num texto só
# ("PEDREIRO (CE-Fortaleza)") — 135 linhas para 63 cargos. Ver
# `CADASTRO_DE_PESSOAS.md` e `core/cadastros/cargos.py`.
# ---------------------------------------------------------------------------
class Cargo(Base):
    """O que a pessoa faz. Um por nome, com o CBO só em dígitos."""
    __tablename__ = "cargos"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    nome: Mapped[str] = mapped_column(Text, nullable=False)
    cbo: Mapped[Optional[str]] = mapped_column(Text)
    descricao: Mapped[Optional[str]] = mapped_column(Text)
    riscos: Mapped[Optional[str]] = mapped_column(Text)
    epis: Mapped[Optional[str]] = mapped_column(Text)
    # A diária de referência, que era da antiga `Funcao` (migração 105).
    valor_diaria: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    ativo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    atualizado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class Convencao(Base):
    """O acordo coletivo que fixa o piso. "CE-Fortaleza", "Sem Convenção"."""
    __tablename__ = "convencoes"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    nome: Mapped[str] = mapped_column(Text, nullable=False)
    uf: Mapped[Optional[str]] = mapped_column(Text)
    mes_data_base: Mapped[Optional[int]] = mapped_column(SmallInteger)
    sindicato: Mapped[Optional[str]] = mapped_column(Text)
    observacoes: Mapped[Optional[str]] = mapped_column(Text)
    ativo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    atualizado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class CargoConvencao(Base):
    """O cruzamento: o piso e a categoria deste cargo nesta convenção."""
    __tablename__ = "cargo_convencao"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    cargo_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("cargos.id"), nullable=False)
    convencao_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("convencoes.id"), nullable=False)
    categoria: Mapped[Optional[str]] = mapped_column(Text)
    salario_piso: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    valor_diaria: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    ativo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    ref_pipefy: Mapped[Optional[str]] = mapped_column(Text)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    atualizado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    cargo: Mapped[Cargo] = relationship()
    convencao: Mapped[Convencao] = relationship()


class CargoConvencaoSalario(Base):
    """O histórico do piso. `vigencia_fim` nulo = é o piso de hoje."""
    __tablename__ = "cargo_convencao_salarios"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    cargo_convencao_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("cargo_convencao.id"), nullable=False)
    salario_piso: Mapped[Decimal] = mapped_column(Numeric(14, 2), nullable=False)
    valor_diaria: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    vigencia_inicio: Mapped[date] = mapped_column(Date, nullable=False)
    vigencia_fim: Mapped[Optional[date]] = mapped_column(Date)
    motivo: Mapped[Optional[str]] = mapped_column(Text)
    usuario_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("usuarios.id"))
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class Colaborador(Base):
    """Cadastro enxuto: o suficiente para pagar e para criticar o que se paga."""
    __tablename__ = "colaboradores"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    nome: Mapped[str] = mapped_column(Text, nullable=False)
    cpf: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    # O OPERADOR DO ERP QUE É ESTA PESSOA (migração 096). Nulo é o normal:
    # a maioria de quem trabalha não entra no sistema. Quando existe,
    # desligar o colaborador desliga o acesso dele — que era justamente o que
    # ninguém lembrava de fazer à mão.
    usuario_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("usuarios.id"))
    matricula: Mapped[Optional[str]] = mapped_column(Text)
    # ⚑ `funcao_id` SAIU DO MODELO na migração 105 (16/11/2026). Decisão do
    # dono: *"em relação a cargo e função, vamos chamar só de cargo e
    # acabou."* No banco a coluna continua existindo como CÓPIA AUTOMÁTICA de
    # `cargo_id`, só para as consultas antigas do ponto e do portal
    # continuarem valendo. Mapeá-la aqui faria o ORM tentar escrever numa
    # coluna gerada — e o banco recusa, com razão. Quem quer saber o que a
    # pessoa faz usa `cargo_id`.
    obra_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("obras.id"))
    admissao: Mapped[Optional[date]] = mapped_column(Date)
    demissao: Mapped[Optional[date]] = mapped_column(Date)
    regime: Mapped[str] = mapped_column(Text, nullable=False, default="CLT")
    valor_diaria: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    aux_alimentacao: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    aux_transporte: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    pix_chave: Mapped[Optional[str]] = mapped_column(Text)
    pix_tipo: Mapped[Optional[str]] = mapped_column(Text)
    banco: Mapped[Optional[str]] = mapped_column(Text)
    agencia: Mapped[Optional[str]] = mapped_column(Text)
    conta: Mapped[Optional[str]] = mapped_column(Text)
    telefone: Mapped[Optional[str]] = mapped_column(Text)
    situacao: Mapped[str] = mapped_column(Text, nullable=False, default="ATIVO")
    # ETAPA ≠ SITUAÇÃO, e confundir as duas foi o defeito do Pipefy. `situacao`
    # responde "esta pessoa está na empresa?" e manda na folha; `etapa` responde
    # "o que falta fazer neste cadastro?" e manda na fila de trabalho do DP.
    etapa: Mapped[str] = mapped_column(Text, nullable=False, default="CONCLUIDO")
    ref_pipefy: Mapped[Optional[str]] = mapped_column(Text)
    observacoes: Mapped[Optional[str]] = mapped_column(Text)

    # ---- O CADASTRO COMPLETO (migrações 085 e 086). De onde vem cada campo:
    # o cenário do Make "Cadastro de Colaboradores - Botão" escrevia as 74
    # colunas da aba "Dados Documentos" a partir destes campos do pipe.
    cargo_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("cargos.id"))
    convencao_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("convencoes.id"))
    data_nascimento: Mapped[Optional[date]] = mapped_column(Date)
    sexo: Mapped[Optional[str]] = mapped_column(Text)
    nome_mae: Mapped[Optional[str]] = mapped_column(Text)
    nome_pai: Mapped[Optional[str]] = mapped_column(Text)
    estado_civil: Mapped[Optional[str]] = mapped_column(Text)
    escolaridade: Mapped[Optional[str]] = mapped_column(Text)
    naturalidade: Mapped[Optional[str]] = mapped_column(Text)
    naturalidade_uf: Mapped[Optional[str]] = mapped_column(Text)
    rg: Mapped[Optional[str]] = mapped_column(Text)
    rg_orgao: Mapped[Optional[str]] = mapped_column(Text)
    rg_uf: Mapped[Optional[str]] = mapped_column(Text)
    rg_emissao: Mapped[Optional[date]] = mapped_column(Date)
    pis: Mapped[Optional[str]] = mapped_column(Text)
    ctps_numero: Mapped[Optional[str]] = mapped_column(Text)
    ctps_serie: Mapped[Optional[str]] = mapped_column(Text)
    ctps_uf: Mapped[Optional[str]] = mapped_column(Text)
    ctps_emissao: Mapped[Optional[date]] = mapped_column(Date)
    ctps_digital: Mapped[Optional[bool]] = mapped_column(Boolean)
    primeiro_emprego: Mapped[Optional[bool]] = mapped_column(Boolean)
    cep: Mapped[Optional[str]] = mapped_column(Text)
    logradouro: Mapped[Optional[str]] = mapped_column(Text)
    numero_endereco: Mapped[Optional[str]] = mapped_column(Text)
    complemento: Mapped[Optional[str]] = mapped_column(Text)
    bairro: Mapped[Optional[str]] = mapped_column(Text)
    municipio: Mapped[Optional[str]] = mapped_column(Text)
    uf: Mapped[Optional[str]] = mapped_column(Text)
    email: Mapped[Optional[str]] = mapped_column(Text)
    vinculo: Mapped[Optional[str]] = mapped_column(Text)
    tipo_contrato: Mapped[Optional[str]] = mapped_column(Text)
    empresa_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("empresas.id"))
    cnpj_admissao: Mapped[Optional[str]] = mapped_column(Text)
    razao_social_pj: Mapped[Optional[str]] = mapped_column(Text)
    cnpj_pj: Mapped[Optional[str]] = mapped_column(Text)
    contrato_experiencia: Mapped[Optional[str]] = mapped_column(Text)
    data_inicio: Mapped[Optional[date]] = mapped_column(Date)
    salario: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    mensalista: Mapped[Optional[bool]] = mapped_column(Boolean)
    valor_mes: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    categoria_alimentacao: Mapped[Optional[str]] = mapped_column(Text)
    categoria_transporte: Mapped[Optional[str]] = mapped_column(Text)
    meio_transporte: Mapped[Optional[str]] = mapped_column(Text)
    recebe_gratificacao: Mapped[Optional[bool]] = mapped_column(Boolean)
    valor_gratificacao: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    parcela_unica: Mapped[Optional[bool]] = mapped_column(Boolean)
    recebe_via_sp: Mapped[Optional[bool]] = mapped_column(Boolean)
    cesta_basica_extra: Mapped[Optional[bool]] = mapped_column(Boolean)
    vale_refeicao: Mapped[Optional[bool]] = mapped_column(Boolean)
    adicional_transferencia: Mapped[Optional[bool]] = mapped_column(Boolean)
    observacao_auxilio: Mapped[Optional[str]] = mapped_column(Text)
    solicitar_salario_familia: Mapped[Optional[bool]] = mapped_column(Boolean)
    requerente: Mapped[Optional[str]] = mapped_column(Text)
    responsavel_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("usuarios.id"))
    id_fortes: Mapped[Optional[str]] = mapped_column(Text)
    convencao_categoria: Mapped[Optional[str]] = mapped_column(Text)
    aviso_previo: Mapped[Optional[date]] = mapped_column(Date)
    ultimo_dia: Mapped[Optional[date]] = mapped_column(Date)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    atualizado_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())

    obra: Mapped[Optional[Obra]] = relationship()
    # ⚑ ENTRA NA MIGRAÇÃO 105, no lugar da antiga `funcao`: cargo e função
    # viraram a mesma coisa, e é daqui que sai o nome do que a pessoa faz e a
    # diária de referência dela.
    cargo: Mapped[Optional[Cargo]] = relationship()


# ---------------------------------------------------------------------------
# A empresa que executa a obra (migração 038)
# ---------------------------------------------------------------------------
class Empresa(Base):
    """O CNPJ que compra, contrata e fatura.

    A BWS passa a operar com mais de um. Cada obra aponta para a empresa que
    a executa, e é dela que sai o e-mail da cotação, a logo do relatório e,
    amanhã, a nota fiscal.

    A conta de envio mora aqui, e não numa variável do Render, porque é o que
    permite "Construtora A" mandar de compras@a e "Construtora B" de
    compras@b sem ninguém mexer em configuração de servidor. A senha vai
    CIFRADA (ver `core/comum/segredos.py`) — nunca em claro.
    """
    __tablename__ = "empresas"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    razao_social: Mapped[str] = mapped_column(Text, nullable=False)
    nome_fantasia: Mapped[Optional[str]] = mapped_column(Text)
    cnpj: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    inscricao_estadual: Mapped[Optional[str]] = mapped_column(Text)
    inscricao_municipal: Mapped[Optional[str]] = mapped_column(Text)

    cep: Mapped[Optional[str]] = mapped_column(Text)
    logradouro: Mapped[Optional[str]] = mapped_column(Text)
    numero: Mapped[Optional[str]] = mapped_column(Text)
    complemento: Mapped[Optional[str]] = mapped_column(Text)
    bairro: Mapped[Optional[str]] = mapped_column(Text)
    municipio: Mapped[Optional[str]] = mapped_column(Text)
    uf: Mapped[Optional[str]] = mapped_column(Text)

    telefone: Mapped[Optional[str]] = mapped_column(Text)
    email: Mapped[Optional[str]] = mapped_column(Text)
    site: Mapped[Optional[str]] = mapped_column(Text)

    # A empresa pode USAR A CONTA DE ENVIO DE OUTRA (migração 067): mesmo
    # servidor, mesmo usuário e mesma senha, mudando só como ela aparece para
    # quem recebe. Nulo = conta própria, que é o caso comum.
    conta_email_de_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("empresas.id"))
    logo: Mapped[Optional[bytes]] = mapped_column(LargeBinary)
    logo_mime: Mapped[Optional[str]] = mapped_column(Text)
    logo_nome: Mapped[Optional[str]] = mapped_column(Text)

    smtp_servidor: Mapped[Optional[str]] = mapped_column(Text)
    smtp_porta: Mapped[Optional[int]] = mapped_column(Integer)
    smtp_usuario: Mapped[Optional[str]] = mapped_column(Text)
    smtp_senha_cifrada: Mapped[Optional[str]] = mapped_column(Text)
    # ----- emissão de nota fiscal (migração 047) -----
    # POR EMPRESA, e não constante no código, porque são duas empresas em
    # municípios diferentes: uma emite no Eusébio/CE, outra em Petrolina/PE.
    # MANUAL e HOMOLOGAÇÃO são os padrões de propósito — emitir nota é ato
    # irreversível, e empresa recém-cadastrada não sai emitindo sozinha.
    emissao_modo: Mapped[str] = mapped_column(Text, nullable=False, default="MANUAL")
    emissao_municipio: Mapped[Optional[str]] = mapped_column(Text)
    emissao_codigo_ibge: Mapped[Optional[str]] = mapped_column(Text)
    emissao_url_base: Mapped[Optional[str]] = mapped_column(Text)
    emissao_canal: Mapped[str] = mapped_column(Text, nullable=False, default="NACIONAL")
    emissao_token_cifrado: Mapped[Optional[str]] = mapped_column(Text)
    emissao_serie: Mapped[Optional[str]] = mapped_column(Text)
    emissao_aliquota_iss: Mapped[Optional[Decimal]] = mapped_column(Numeric(6, 4))
    emissao_codigo_servico: Mapped[Optional[str]] = mapped_column(Text)
    emissao_ambiente: Mapped[str] = mapped_column(Text, nullable=False, default="HOMOLOGACAO")

    smtp_seguranca: Mapped[str] = mapped_column(Text, nullable=False,
                                                default="STARTTLS")
    smtp_remetente: Mapped[Optional[str]] = mapped_column(Text)
    smtp_responder_para: Mapped[Optional[str]] = mapped_column(Text)
    smtp_conferido_em: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True))

    ativo: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    padrao: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    criado_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())
    atualizado_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())

    def __repr__(self) -> str:  # pragma: no cover
        return f"<Empresa {self.id} {self.cnpj} {self.razao_social!r}>"


class EnvioEmail(Base):
    """O registro de cada e-mail que saiu do sistema.

    Existe para responder à pergunta do comprador — "isso foi mandado
    mesmo?" — sem depender da caixa de e-mail de ninguém. Guarda o corpo
    inteiro de propósito: seis meses depois, "o que foi que a gente pediu?"
    é uma pergunta real.

    O que ele NÃO prova: `ENVIADO` quer dizer que o servidor de saída aceitou
    a mensagem. Não quer dizer entregue, e muito menos lido.
    """
    __tablename__ = "envios_email"
    __table_args__ = (
        Index("idx_envios_entidade", "entidade_tipo", "entidade_id"),
        Index("idx_envios_destinatario", "destinatario_tipo", "destinatario_id"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    empresa_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("empresas.id"))
    entidade_tipo: Mapped[str] = mapped_column(Text, nullable=False)
    entidade_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    destinatario_tipo: Mapped[Optional[str]] = mapped_column(Text)
    destinatario_id: Mapped[Optional[int]] = mapped_column(BigInteger)

    para: Mapped[list[str]] = mapped_column(ARRAY(Text), nullable=False,
                                            default=list)
    copia: Mapped[list[str]] = mapped_column(ARRAY(Text), nullable=False,
                                             default=list)
    responder_para: Mapped[Optional[str]] = mapped_column(Text)
    # O Message-ID que ESTE envio gerou. A resposta do outro lado traz este
    # valor em In-Reply-To/References — é por ele que a leitura da caixa de
    # entrada casa a resposta com o que a originou, sem depender de ninguém
    # manter o assunto intacto ao responder.
    message_id: Mapped[Optional[str]] = mapped_column(Text)
    assunto: Mapped[str] = mapped_column(Text, nullable=False)
    corpo: Mapped[str] = mapped_column(Text, nullable=False)
    anexos: Mapped[list] = mapped_column(JSONB, nullable=False, default=list)

    situacao: Mapped[str] = mapped_column(Text, nullable=False)
    erro: Mapped[Optional[str]] = mapped_column(Text)
    enviado_por: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("usuarios.id"))
    criado_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())


class IndiceEconomico(Base):
    """Um índice publicado, mês a mês (migração 050).

    Guarda a VARIAÇÃO MENSAL em porcento, que é como o Banco Central publica no
    SGS — o INCC-DI é a série 192. O número-índice se reconstrói acumulando:
    quem guarda variação produz o acumulado de qualquer período; quem guarda só
    o acumulado não consegue voltar.

    A `fonte` distingue o que veio do Banco Central do que alguém digitou. Não
    é burocracia: o INCC-DI do mês só sai por volta do dia 25, e quando o
    serviço estiver fora do ar alguém precisa poder lançar o número do boletim
    da FGV — mas o relatório tem de deixar claro qual linha é qual.
    """
    __tablename__ = "indices_economicos"

    codigo: Mapped[str] = mapped_column(Text, primary_key=True)
    competencia: Mapped[date] = mapped_column(Date, primary_key=True)
    variacao_pct: Mapped[Decimal] = mapped_column(Numeric(12, 6), nullable=False)
    # O NÚMERO-ÍNDICE (migração 068), acumulado pelo sistema a partir das
    # variações, base 100 no mês mais antigo da série. Pedido do dono: *"a
    # gente precisa do índice mesmo, não só variação (…) caso a gente queira
    # saber qual índice inicial, qual índice final"*.
    #
    # ⚠️ O número absoluto depende da base e NÃO é o do boletim da FGV; a RAZÃO
    # entre dois meses é idêntica, e é ela que vira o fator de reajuste.
    numero_indice: Mapped[Optional[Decimal]] = mapped_column(Numeric(18, 6))
    fonte: Mapped[str] = mapped_column(Text, nullable=False, default="BCB-SGS")
    coletado_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())


class DrivePasta(Base):
    """Onde cada pasta da árvore do Drive foi parar (migração 070).

    Pedido do dono em 17/09/2026: a documentação organizada em
    `Obras/<código da obra>` e `Arquivo/<...>`, para achar no computador sem
    depender do ERP — e para o banco parar de carregar arquivo.

    Guarda o id porque o Drive identifica pasta por id, não por caminho: se
    alguém renomear a pasta lá, isto continua valendo. Apagar uma linha daqui
    não apaga nada no Drive; só faz o sistema procurar (ou criar) de novo.
    """
    __tablename__ = "drive_pastas"

    chave: Mapped[str] = mapped_column(Text, primary_key=True)
    file_id: Mapped[str] = mapped_column(Text, nullable=False)
    nome: Mapped[Optional[str]] = mapped_column(Text)
    criado_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())


class IndiceAncora(Base):
    """O ponto de referência do número-índice (migração 069).

    O Banco Central republica só a VARIAÇÃO mensal, então o sistema acumula o
    número-índice sozinho — e acumular exige escolher onde a régua começa. Sem
    esta linha, a régua começa em 100 no mês mais antigo guardado, e o número
    de cada mês não bate com o do boletim, que usa outra base.

    Aqui fica o número oficial de UM mês, digitado de um boletim ou de um
    contrato. A série inteira é recalculada a partir dele: para a frente
    multiplicando pelas variações, para trás dividindo. As variações não mudam
    — muda só o ponto de partida.

    Uma âncora por índice, de propósito: duas que não fechem entre si partiriam
    a série em dois trechos incompatíveis, e o fator entre meses de lados
    diferentes sairia errado com cara de certo.
    """
    __tablename__ = "indices_ancora"

    codigo: Mapped[str] = mapped_column(Text, primary_key=True)
    competencia: Mapped[date] = mapped_column(Date, nullable=False)
    numero_indice: Mapped[Decimal] = mapped_column(Numeric(18, 6), nullable=False)
    # De onde veio o número, escrito por quem digitou.
    observacao: Mapped[Optional[str]] = mapped_column(Text)
    definido_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())
    definido_por: Mapped[Optional[int]] = mapped_column(BigInteger)


class EmpresaCertificado(Base):
    """O certificado digital A1 da empresa (migração 053).

    Duas coisas dependem dele: a emissão automática da nota de serviço — no
    padrão nacional a DPS vai ASSINADA — e o aviso de vencimento na agenda.

    O ARQUIVO E A SENHA VÃO CIFRADOS, com a mesma chave que já protege a senha
    de e-mail. Certificado digital é a assinatura da empresa: quem o tem,
    assina no nome dela. Uma cópia do banco não pode bastar.

    A VALIDADE É LIDA DE DENTRO DO ARQUIVO, nunca digitada. Campo de data que a
    pessoa preenche é campo que ela erra — e aqui o erro só apareceria no dia
    em que a nota não sai.
    """
    __tablename__ = "empresa_certificados"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    empresa_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("empresas.id", ondelete="CASCADE"), nullable=False)
    arquivo_cifrado: Mapped[str] = mapped_column(Text, nullable=False)
    senha_cifrada: Mapped[str] = mapped_column(Text, nullable=False)
    nome_arquivo: Mapped[Optional[str]] = mapped_column(Text)

    titular: Mapped[Optional[str]] = mapped_column(Text)
    documento: Mapped[Optional[str]] = mapped_column(Text)
    emissor: Mapped[Optional[str]] = mapped_column(Text)
    numero_serie: Mapped[Optional[str]] = mapped_column(Text)
    valido_de: Mapped[Optional[date]] = mapped_column(Date)
    valido_ate: Mapped[date] = mapped_column(Date, nullable=False)

    situacao: Mapped[str] = mapped_column(Text, nullable=False, default="ATIVO")
    observacao: Mapped[Optional[str]] = mapped_column(Text)
    enviado_por: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("usuarios.id"))
    criado_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())


# ---------------------------------------------------------------------------
# ACOMPANHAMENTO — a gestão burocrática da obra (migração 072)
#
# Pedido do dono em 17/09/2026, aprovado em 18/09. O desenho está em
# `app/apps/erp/ACOMPANHAMENTO.md`, e a razão de cada campo (e de cada campo
# que NÃO existe) está na própria migração.
# ---------------------------------------------------------------------------
class SituacaoProcesso(str, enum.Enum):
    """Onde o assunto está, do ponto de vista de quem espera resposta.

    Sete estados e nenhum deles trava o outro: pular, voltar e fechar fora de
    ordem é permitido, porque o órgão não segue ordem nenhuma. Falta um que
    NÃO está aqui de propósito — "parado" —, porque parado é conclusão do
    sistema (dias sem andamento), não campo que alguém marca.
    """
    RASCUNHO = "RASCUNHO"
    PROTOCOLADO = "PROTOCOLADO"
    EM_ANALISE = "EM_ANALISE"
    EXIGENCIA = "EXIGENCIA"
    DEFERIDO = "DEFERIDO"
    INDEFERIDO = "INDEFERIDO"
    ARQUIVADO = "ARQUIVADO"


class Processo(Base):
    """Um assunto com começo, meio e fim, que corre fora da BWS."""
    __tablename__ = "processos"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    numero: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    assunto: Mapped[str] = mapped_column(Text, nullable=False)
    tipo: Mapped[str] = mapped_column(Text, nullable=False)
    obra_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("obras.id"))
    empresa_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("empresas.id"))
    orgao: Mapped[Optional[str]] = mapped_column(Text)
    responsavel_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("usuarios.id"))
    situacao: Mapped[str] = mapped_column(Text, nullable=False, default="RASCUNHO")
    onde_esta: Mapped[Optional[str]] = mapped_column(Text)
    protocolo: Mapped[Optional[str]] = mapped_column(Text)
    protocolado_em: Mapped[Optional[date]] = mapped_column(Date)
    previsao: Mapped[Optional[date]] = mapped_column(Date)
    documento_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("anexos.id"))
    encerrado_em: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    criado_por: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("usuarios.id"))
    criado_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())
    atualizado_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())

    def __repr__(self) -> str:  # pragma: no cover
        return f"<Processo {self.numero} {self.assunto!r} {self.situacao}>"


class ProcessoAndamento(Base):
    """A frase que alguém escreveu ao ligar para o órgão.

    Data e autor entram sozinhos. Os três opcionais (onde está, previsão,
    situação) existem para a MESMA frase mudar o estado do processo sem abrir
    outro formulário — foi a exigência mais forte do dono sobre este módulo.
    """
    __tablename__ = "processo_andamentos"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    processo_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("processos.id", ondelete="CASCADE"), nullable=False)
    texto: Mapped[str] = mapped_column(Text, nullable=False)
    onde_esta: Mapped[Optional[str]] = mapped_column(Text)
    previsao: Mapped[Optional[date]] = mapped_column(Date)
    situacao: Mapped[Optional[str]] = mapped_column(Text)
    anexo_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("anexos.id"))
    por_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("usuarios.id"))
    em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())


class ProcessoPasso(Base):
    """Um item da lista de sugestões do processo (migração 073).

    Repare no que NÃO existe aqui: `obrigatorio`, `depende_de`, `quem_marca`.
    A ausência é a regra — a lista lembra, não barra.
    """
    __tablename__ = "processo_passos"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    processo_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("processos.id", ondelete="CASCADE"), nullable=False)
    texto: Mapped[str] = mapped_column(Text, nullable=False)
    ordem: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    feito_em: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    feito_por: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("usuarios.id"))
    criado_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())


class ProcessoOficio(Base):
    """O ofício gerado pelo sistema (migração 074).

    Guarda o CORPO como foi enviado, e não só o modelo: regerar a partir do
    modelo meses depois daria outro texto, e aí o papel que está no órgão e o
    que está no sistema divergiriam sem ninguém perceber.
    """
    __tablename__ = "processo_oficios"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    processo_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("processos.id", ondelete="CASCADE"), nullable=False)
    empresa_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("empresas.id"))
    ano: Mapped[int] = mapped_column(Integer, nullable=False)
    sequencia: Mapped[int] = mapped_column(Integer, nullable=False)
    numero: Mapped[str] = mapped_column(Text, nullable=False)
    destinatario: Mapped[Optional[str]] = mapped_column(Text)
    assunto: Mapped[Optional[str]] = mapped_column(Text)
    corpo: Mapped[str] = mapped_column(Text, nullable=False)
    documento_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    criado_por: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("usuarios.id"))
    criado_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())


# ---------------------------------------------------------------------------
# DEPENDENTES E A HISTÓRIA DA PESSOA (migração 087)
#
# O Pipefy guardava dependente em 11 campos fixos (teto de 5 filhos) e não
# guardava história nenhuma: readmitir sobrescrevia a admissão anterior, e
# trocar prestador por CTPS apagava o período de prestador.
# ---------------------------------------------------------------------------
class ColaboradorDependente(Base):
    __tablename__ = "colaborador_dependentes"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    colaborador_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("colaboradores.id"), nullable=False)
    nome: Mapped[str] = mapped_column(Text, nullable=False)
    parentesco: Mapped[str] = mapped_column(Text, nullable=False)
    data_nascimento: Mapped[Optional[date]] = mapped_column(Date)
    cpf: Mapped[Optional[str]] = mapped_column(Text)
    salario_familia: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    dependente_ir: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    observacoes: Mapped[Optional[str]] = mapped_column(Text)
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    atualizado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class ColaboradorVinculo(Base):
    """Cada passagem da pessoa pela empresa. `demissao` nulo = é a de hoje."""
    __tablename__ = "colaborador_vinculos"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    colaborador_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("colaboradores.id"), nullable=False)
    vinculo: Mapped[str] = mapped_column(Text, nullable=False)
    tipo_contrato: Mapped[Optional[str]] = mapped_column(Text)
    empresa_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("empresas.id"))
    cnpj_admissao: Mapped[Optional[str]] = mapped_column(Text)
    cargo_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("cargos.id"))
    convencao_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("convencoes.id"))
    obra_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("obras.id"))
    salario: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    matricula: Mapped[Optional[str]] = mapped_column(Text)
    admissao: Mapped[date] = mapped_column(Date, nullable=False)
    demissao: Mapped[Optional[date]] = mapped_column(Date)
    aviso_previo: Mapped[Optional[date]] = mapped_column(Date)
    ultimo_dia: Mapped[Optional[date]] = mapped_column(Date)
    forma_desligamento: Mapped[Optional[str]] = mapped_column(Text)
    motivo: Mapped[Optional[str]] = mapped_column(Text)
    vinculo_anterior_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("colaborador_vinculos.id"))
    usuario_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("usuarios.id"))
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class ColaboradorEtapa(Base):
    """Uma mudança de etapa do cadastro: de onde para onde, quando e por quem.

    Sem ela, "este cadastro está há quanto tempo parado?" não tem resposta — e
    era essa a pergunta que o quadro do Pipefy respondia de graça, só por ser um
    quadro. É o que se perde ao trocar quadro por tela, e o que esta tabela
    devolve.
    """
    __tablename__ = "colaborador_etapas"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    colaborador_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("colaboradores.id"), nullable=False)
    de: Mapped[Optional[str]] = mapped_column(Text)
    para: Mapped[str] = mapped_column(Text, nullable=False)
    motivo: Mapped[Optional[str]] = mapped_column(Text)
    # NULL quando foi o sistema (a bifurcação automática pelo vínculo). A tela
    # precisa poder dizer "automático" em vez de inventar um nome.
    usuario_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("usuarios.id"))
    automatico: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    criado_em: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())


class ColaboradorAlteracao(Base):
    """Alteração de salário, cargo, obra ou convenção DESTA pessoa.

    Diferente do histórico de piso (`CargoConvencaoSalario`): lá é o mínimo que
    a convenção manda; aqui é o que esta pessoa recebe, e por quê.
    """
    __tablename__ = "colaborador_alteracoes"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    colaborador_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("colaboradores.id"), nullable=False)
    vinculo_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("colaborador_vinculos.id"))
    tipo: Mapped[str] = mapped_column(Text, nullable=False)
    vigencia: Mapped[date] = mapped_column(Date, nullable=False)
    cargo_de_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("cargos.id"))
    cargo_para_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("cargos.id"))
    convencao_de_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("convencoes.id"))
    convencao_para_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("convencoes.id"))
    obra_de_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("obras.id"))
    obra_para_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("obras.id"))
    salario_de: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    salario_para: Mapped[Optional[Decimal]] = mapped_column(Numeric(14, 2))
    motivo: Mapped[Optional[str]] = mapped_column(Text)
    justificativa: Mapped[Optional[str]] = mapped_column(Text)
    usuario_id: Mapped[Optional[int]] = mapped_column(BigInteger, ForeignKey("usuarios.id"))
    criado_em: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
