# -*- coding: utf-8 -*-
"""
OS DIARISTAS: quem tem dia de DIÁRIA no mês, e quantos.

*"E cadê os diaristas? Não entrou diaristas."* (dono, 28/09/2026)

⚠️ A REGRA JÁ EXISTIA — o que faltava era ligá-la. `folha_vinculo.py` é tradução
fiel de uma fórmula que roda em produção (coluna AH da aba Mobponto), e a
descoberta que ela carrega é esta: **o vínculo é decidido POR DIA, não por
pessoa.** A mesma pessoa tem dias de diária e dias de CTPS no mês em que foi
registrada — os dias entre começar a trabalhar e ser admitida são diária; do
registro em diante, CTPS.

Classificar por pessoa jogaria o mês inteiro de quem foi admitido no meio do
período para um lado só, e metade do dinheiro iria pelo caminho errado.

⚠️ O QUE ISTO JÁ CONSEGUE, E O QUE AINDA NÃO:

  **consegue** — dizer QUEM tem dia de diária e QUANTOS dias, porque para isso
  basta a DATA de cada dia de ponto (que está guardada) mais as duas datas do
  cadastro (Data de Início e Data de Admissão).

  **não consegue** — dizer QUANTO pagar. O valor da diária não está em nenhuma
  coluna que eu tenha confirmado, e os acréscimos (+20 feriado, +10 sábado, +20
  domingo, VIGIA fora) dependem de saber a OBRA e a situação de cada dia — que
  vêm dos campos do ponto cujo nome ainda não é conhecido.

  E a diferença entre as duas coisas fica DITA na tela. Mostrar "R$ 0,00" onde
  falta o valor da diária seria pior do que mostrar "falta o valor": zero tem cara
  de resposta.
"""
from __future__ import annotations

import calendar
import datetime as dt
import logging
import unicodedata
from decimal import Decimal

from . import colaboradores, folha_vinculo, ponto

logger = logging.getLogger("analisesps.folha")


def _cadastro_para_a_regra(ficha: dict) -> dict:
    """A ficha no formato que `folha_vinculo.classificar_dia` espera."""
    return {"inicio": ficha.get("data_inicio"),
            "admissao": ficha.get("data_admissao"),
            "tipo": ficha.get("tipo"),
            "contrato": ficha.get("tipo_contrato")}


def levantar(ano: int, mes: int) -> dict:
    """Quem trabalhou como diarista no mês, e quantos dias cada um.

    Sai da carga do ponto do mês cruzada com o cadastro. Sem carga do ponto não há
    o que dizer — e a tela diz isso, em vez de mostrar lista vazia."""
    from .db import consultar

    carga = None
    try:
        carga = ponto.carga_para_a_folha(ano, mes)       # a base mista (21/10/2026)
    except Exception:  # noqa: BLE001 — a tela tem de dizer o que houve
        logger.exception("Diaristas: não consegui ler a carga do ponto")
    if not carga:
        return {"tem_ponto": False, "pessoas": [], "carga": None,
                "dias_de_diaria": 0, "quantos": 0, "sem_cadastro": []}

    # Os dias por pessoa, de uma consulta só. A data é o que a regra precisa.
    linhas = consultar(
        "SELECT cpf, nome, data FROM analisesps.ponto_dia "
        " WHERE carga_id = ? AND data IS NOT NULL ORDER BY cpf, data",
        (carga["id"],)) if carga.get("id") else []
    dias_por_cpf: dict = {}
    nome_do_ponto: dict = {}
    for cpf, nome, data in linhas:
        dias_por_cpf.setdefault(cpf, []).append(data)
        nome_do_ponto.setdefault(cpf, nome or "")
    # A base mista (21/10/2026): do início do ponto eletrônico em diante, os dias
    # dele — só os dias COM batida (dia de diária é dia trabalhado).
    corte, novos = ponto._ponto_novo(ano, mes)
    if corte is not None:
        for cpf in set(dias_por_cpf) | set(novos):
            antes = [d for d in dias_por_cpf.get(cpf, []) if d < corte]
            depois = [d["data"] for d in (novos.get(cpf) or {}).get("dias", []) if any(d["marcacoes"])]
            if antes or depois:
                dias_por_cpf[cpf] = sorted(antes + depois)
            else:
                dias_por_cpf.pop(cpf, None)
            if cpf in novos:
                nome_do_ponto.setdefault(cpf, novos[cpf].get("nome") or "")

    fichas = colaboradores.para_a_folha(list(dias_por_cpf))   # + ERP, 26/11/2026
    obras_por_nome = colaboradores.codigos_das_obras()

    pessoas, sem_cadastro = [], []
    for cpf, dias in dias_por_cpf.items():
        ficha = fichas.get(cpf)
        if not ficha:
            # ⚠️ NÃO DESAPARECE DA LISTA. Quem bate ponto e não está no cadastro é
            # justamente o caso que dá confusão — e esconder faria alguém
            # trabalhar e não receber, sem nada na tela.
            sem_cadastro.append({"cpf": cpf, "nome": nome_do_ponto.get(cpf, ""),
                                 "dias": len(dias)})
            continue
        contagem = folha_vinculo.classificar_dias(
            dias, _cadastro_para_a_regra(ficha))
        de_diaria = contagem.get(folha_vinculo.DIARIA, 0)
        if not de_diaria:
            continue
        pessoas.append({
            "cpf": cpf, "cpf_bonito": ficha.get("cpf_bonito", ""),
            "nome": ficha.get("nome") or nome_do_ponto.get(cpf, ""),
            "cargo": ficha.get("cargo", ""),
            "obra": colaboradores.resolver_obra(ficha, obras_por_nome),
            "link_pipefy": ficha.get("link_pipefy", ""),
            "dias_de_diaria": de_diaria,
            "dias_de_ctps": contagem.get(folha_vinculo.CTPS, 0),
            "dias_sem_decidir": (contagem.get(folha_vinculo.FALTA_DATA, 0)
                                 + contagem.get(folha_vinculo.NAO_ENCONTRADO, 0)),
            "data_inicio": ficha.get("data_inicio"),
            "data_admissao": ficha.get("data_admissao"),
            "tipo_contrato": ficha.get("tipo_contrato", ""),
            "contagem": contagem,
        })

    # Quem tem dia sem decidir vem primeiro: é o cadastro pela metade, e é o que
    # trava o pagamento.
    pessoas.sort(key=lambda p: (p["dias_sem_decidir"] == 0,
                                (p["nome"] or "").lower()))
    return {
        "tem_ponto": True, "carga": carga, "pessoas": pessoas,
        "quantos": len(pessoas),
        "dias_de_diaria": sum(p["dias_de_diaria"] for p in pessoas),
        "com_pendencia": [p for p in pessoas if p["dias_sem_decidir"]],
        "sem_cadastro": sem_cadastro,
        # ⚠️ O QUE FALTA PARA VIRAR DINHEIRO. Fica no resultado para a tela dizer,
        # em vez de mostrar zero com cara de resposta.
        "falta_para_pagar": [
            "o VALOR da diária de cada colaborador (coluna não encontrada no cadastro)",
            "o nome dos campos de cada dia do ponto, que identificam a OBRA do dia "
            "e se foi sábado, domingo ou feriado (acréscimos de +10 e +20)",
        ],
    }


# ===========================================================================
# O PAGAMENTO DOS DIARISTAS — 01/10/2026
#
# O dono: *"a prioridade agora é a de diaristas, que é o próximo que eu vou
# gerar"*, e que as outras folhas herdem o que a da contabilidade ganhou:
# desligados fora, filtros, seleção de quem paga, fechar, gerar e card.
#
# A REGRA É A DA ABA "Diaristas" DA PLANILHA (§7.14.12 e §7.10.4 do
# `docs/FOLHA_DE_PAGAMENTO.md`), lida das fórmulas:
#
#   - só os dias que a regra de vínculo diz DIÁRIA (antes da admissão, ou
#     prestador RPA) — `folha_vinculo`;
#   - VIGIA fica fora (a planilha exclui pela função);
#   - quem está sem valor de diária no cadastro não é pago ("CORRIGIR VALOR
#     DIÁRIA") — aqui fica na lista, marcado, em vez de sumir;
#   - a quantidade do dia: a coluna AJ, traduzida termo a termo mais abaixo
#     (fórmula enviada pelo dono em 02/10/2026);
#   - o valor do dia: quantidade × valor da diária, mais 20 no feriado, 10 no
#     sábado e 20 no domingo;
#   - o diarista NÃO tem desconto de dia compensado (só a diária extra de quem é
#     CTPS tem).
#
# Cada dia mostra quanto contou e por quê — quem confere vê a regra funcionando e
# acha o caso que não bate.
# ===========================================================================
CENTAVO = Decimal("0.01")

# ⚠️ DIARISTA É PAGO POR QUINZENA (dono, 02/10/2026). A primeira versão tinha
# também "mês inteiro" como padrão — suposição minha, retirada.
PERIODOS = {"quinzena": "1ª quinzena (1 a 15)", "fim_de_mes": "2ª quinzena (16 ao fim)"}
# Sob qual pagamento o fechamento fica guardado (a tela de gerar trabalha com
# quinzena e fim de mês).
TIPO_DO_FECHAMENTO = {"quinzena": "quinzena", "fim_de_mes": "fim_de_mes"}


def periodo_sugerido(hoje) -> tuple:
    """`(ano, mes, periodo)` que a tela abre. Até o dia 10, a 2ª quinzena do mês
    anterior (paga no início do mês); depois, a 1ª quinzena do mês corrente."""
    if hoje.day <= 10:
        anterior = hoje.replace(day=1) - dt.timedelta(days=1)
        return anterior.year, anterior.month, "fim_de_mes"
    return hoje.year, hoje.month, "quinzena"
VERBA = "diaria"

# ⚑ OS ACRÉSCIMOS AGORA SÃO CONFIGURAÇÃO, NO ERP (10/11/2026). O dono:
# *"esses números ainda valem atualmente, mas isso é algo que deva ficar
# dentro de uma configuração, o acréscimo da diária."*
#
# Os valores abaixo continuam sendo os PADRÕES — e é de propósito que sejam
# exatamente os de antes: quem nunca abrir a tela de configuração continua
# com a conta que a empresa já faz. Configuração que muda o resultado no
# primeiro dia é armadilha.
#
# A configuração mora no ERP (`app.apps.erp.core.diarias`) porque o cadastro
# mora lá, a folha está indo para lá, e os dois módulos rodam no MESMO
# processo e no MESMO banco — ler de lá não custa uma volta de rede.
ADICIONAL_FERIADO = Decimal("20.00")
ADICIONAL_SABADO = Decimal("10.00")
ADICIONAL_DOMINGO = Decimal("20.00")


def acrescimos_configurados(sessao=None) -> dict:
    """Os acréscimos que o ERP tem gravados, ou os padrões daqui.

    `sessao` é opcional e existe para quem JÁ TEM uma sessão do ERP aberta —
    o teste, e qualquer chamada que venha de dentro de uma transação. Abrir
    uma segunda sessão nesse caso não enxergaria o que ainda não foi gravado.

    ⚠️ **NUNCA LEVANTA.** A folha de diaristas não pode parar porque a tabela
    de parâmetros do ERP não respondeu: sem resposta, valem os padrões — que
    são os números em vigor — e fica o aviso no log.
    """
    try:
        from app.apps.erp.core import diarias
        if sessao is not None:
            c = diarias.configuracao(sessao)
            return {"feriado": Decimal(str(c["feriado"])),
                    "sabado": Decimal(str(c["sabado"])),
                    "domingo": Decimal(str(c["domingo"])),
                    "sem_diaria": [str(f).upper() for f in c["sem_diaria"]]}
        from app.apps.erp.db.database import get_session
        with get_session() as s:
            c = diarias.configuracao(s)
        return {"feriado": Decimal(str(c["feriado"])),
                "sabado": Decimal(str(c["sabado"])),
                "domingo": Decimal(str(c["domingo"])),
                "sem_diaria": [str(f).upper() for f in c["sem_diaria"]]}
    except Exception as e:                              # noqa: BLE001
        logger.warning("analisesps/diaristas: acréscimos do ERP indisponíveis "
                       "(%s) — valendo os padrões", e)
        return {"feriado": ADICIONAL_FERIADO, "sabado": ADICIONAL_SABADO,
                "domingo": ADICIONAL_DOMINGO,
                "sem_diaria": ["VIGIA"]}


def periodo(ano: int, mes: int, qual: str) -> tuple:
    ultimo = calendar.monthrange(int(ano), int(mes))[1]
    if qual == "quinzena":
        return dt.date(ano, mes, 1), dt.date(ano, mes, 15)
    return dt.date(ano, mes, 16), dt.date(ano, mes, ultimo)


def _sem_acento(texto) -> str:
    cru = unicodedata.normalize("NFKD", str(texto or ""))
    return " ".join("".join(c for c in cru if not unicodedata.combining(c))
                    .lower().split())


def e_vigia(ficha: dict, sem_diaria: list = None) -> bool:
    """A função NÃO recebe diária? Igualdade, como a planilha (`W != 'VIGIA'`)
    — "VIGIA NOTURNO" é outra função e recebe diária.

    A lista vem da configuração do ERP (10/11/2026); sem ela, o VIGIA de
    sempre. O nome da função ficou `e_vigia` para não quebrar quem chama —
    o que ela responde é "está na lista de quem não recebe".
    """
    lista = sem_diaria if sem_diaria is not None else ["VIGIA"]
    return _sem_acento(ficha.get("cargo")) in {_sem_acento(f) for f in lista}


# ===========================================================================
# O VIGIA DE PLANTÃO (08/12/2026)
#
# O dono: *"Nós temos alguns vigias que são diaristas. E no pagamento de diárias,
# eles têm uma contabilização dos dias diferentes"* — e a regra, com as palavras
# dele: *"O plantão dobrado, dia e noite, seriam 2 diárias. (…) o valor da diária
# nós já vai ter no cadastro dele, então não precisa multiplicar por 1,5 (…) Ela já
# considera que ele trabalha a mais. Não tem acréscimo de 10 ou de 20 reais em
# feriados ou sábados ou domingos."*
#
#   · QUEM: a função começa com "VIGIA" (VIGIA, VIGIA NOTURNO, VIGIA DIURNO…).
#     Antes o "VIGIA" ficava FORA (a lista de funções sem diária do ERP) e o "VIGIA
#     NOTURNO" recebia como qualquer diarista, com os acréscimos.
#   · O DIA É O PLANTÃO, como o ponto já entrega: a noite das 18h às 6h é UM dia, o
#     da entrada (`data_referencia`). 1 plantão = 1 diária, pelo valor do cadastro.
#   · PLANTÃO DOBRADO (dia e noite no mesmo dia do ponto) = 2 diárias. Reconhecido
#     pelas batidas: dois pares entrada→saída de 10 h ou mais cada (o caso real de
#     22/11: 06:00→17:43 e 18:04→06:00), ou 20 h ou mais trabalhadas no dia. A manhã
#     dobrada DEPOIS da noite já vem do ponto como um dia próprio — conta sozinha.
#   · SEM ACRÉSCIMO de sábado, domingo ou feriado.
#   · O resto é a regra de sempre: só dia de DIÁRIA pelo vínculo (RPA, ou antes da
#     admissão), presença parcial abaixo de 7 h é meia, valor da diária do cadastro.
# ===========================================================================
PLANTAO_MINIMO_S = 10 * 3600       # um par de batidas com isso ou mais é um plantão
DOBRADO_TOTAL_S = 20 * 3600        # ou o dia inteiro com isso ou mais


def e_vigia_de_plantao(ficha: dict) -> bool:
    """A função é de vigia? (começa com "vigia", sem acento e sem caixa)."""
    return _sem_acento(ficha.get("cargo")).startswith("vigia")


def _par(a, b) -> int:
    """Segundos entre duas batidas; a saída antes da entrada passou da meia-noite."""
    if not str(a or "").strip() or not str(b or "").strip():
        return 0
    s = _segundos(b) - _segundos(a)
    return s + SEGUNDOS_DO_DIA if s <= 0 else s


def plantoes_do_dia(lido: dict) -> int:
    """PURA. Quantos plantões o dia do ponto tem: 2 no dobrado, 1 no resto."""
    i, j, k, l = (list(lido.get("horas") or []) + ["", "", "", ""])[:4]
    if _par(i, j) >= PLANTAO_MINIMO_S and _par(k, l) >= PLANTAO_MINIMO_S:
        return 2
    if _segundos(lido.get("total_de_horas")) >= DOBRADO_TOTAL_S:
        return 2
    return 1


# ===========================================================================
# A QUANTIDADE DO DIA — tradução da coluna AJ ("QTD DIÁRIAS") da aba MobPonto.
#
# O dono mandou a fórmula em 02/10/2026, junto com a da AG (horas trabalhadas).
# A primeira versão fora escrita de memória da leitura de 27/09 e estava ERRADA
# no essencial: presença parcial com 7h ou mais vale UMA diária (não meia), e
# abaixo de 7h vale MEIA (não zero).
#
#   I, J, K, L = hr_entrada, hr_almoco, hr_retorno, hr_saida
#   AG = SE(K="";J-I;SE(L="";K-I;L-I))           (fração do dia)
#   X = Tipo de Cadastro   AA = Tipo de Contrato   AH = vínculo do dia
#   Q = presença           M = descrição da falta  AQ = PAGAR DIÁRIA / EXTRA
#   D = dia da semana
#
#   1   — Prestador RPA, PRESENÇA, M ≠ "Falta não justificada"
#       — CTPS em dia de DIÁRIA, PRESENÇA
#       — CTPS em dia de CTPS, PRESENÇA, PAGAR EXTRA, M ≠ "Falta Justificada"
#   1   — Prestador RPA, PRESENÇA PARCIAL, AG > 0,2916 (7h)
#       — CTPS em dia de DIÁRIA, PRESENÇA PARCIAL, AG > 0,2916
#       — CTPS em dia de CTPS, PRESENÇA, PAGAR EXTRA, "Falta Justificada",
#         sábado ou domingo, AG > 0,2708 (6h30)
#       — CTPS em dia de CTPS, PRESENÇA PARCIAL, PAGAR EXTRA, AG > 0,2916
#   0,5 — Prestador RPA, PRESENÇA PARCIAL, AG < 0,2916
#       — Prestador em dia de DIÁRIA, PRESENÇA, "Falta não justificada"
#       — CTPS em dia de DIÁRIA, PRESENÇA PARCIAL, AG < 0,2916
#       — CTPS em dia de CTPS, PRESENÇA, PAGAR EXTRA, "Falta Justificada"
#       — CTPS em dia de CTPS, PRESENÇA PARCIAL, PAGAR EXTRA, AG < 0,2916
#   vazio no resto (e a aba Diaristas só pega AJ > 0).
#
# ⚠️ OS LIMITES SÃO OS NÚMEROS DA FÓRMULA, em fração do dia, e não "7h" redondo:
# 0,2916 dia = 6h59min56s. Comparar em minutos inteiros com 420 daria o mesmo na
# prática, mas o número da planilha é o que vale — e fica aqui para conferência.
# A ordem dos blocos também é a da fórmula: o primeiro que casa decide.
#
# ⚠️ A FÓRMULA NÃO OLHA A OBRA. Dia com presença e sem obra marcada conta; a
# obra cai na do cadastro, e o dia fica marcado para conferência.
# ===========================================================================
LIMITE_PARCIAL = Decimal("0.2916")
LIMITE_FIM_DE_SEMANA = Decimal("0.2708")
SEGUNDOS_DO_DIA = 86400

_PRESTADOR = "prestador de servico"
_RPA = "autonomo (rpa)"
_CTPS = "ctps"
_PRESENCA = "presenca"
_PRESENCA_PARCIAL = "presenca parcial"
_FALTA_JUSTIFICADA = "falta justificada"
_FALTA_NAO_JUSTIFICADA = "falta nao justificada"
PAGAR_DIARIA = "PAGAR DIÁRIA"
PAGAR_EXTRA = "PAGAR EXTRA"


def situacao_do_ponto(texto) -> str:
    """A situação do dia sem o complemento que o Mobponto cola nela.

    O Mobponto manda, por exemplo, "PRESENÇA -[Falta de Equipamento1790619613/
    …]" — a situação seguida das justificativas de cada marcação. A fórmula da
    planilha compara `Q = "PRESENÇA"`; com o complemento, nenhum dia casava e o
    diarista aparecia sem diária com ponto completo (dono, 02/10/2026). Vale o
    que vem antes do "[" (e do traço que o antecede)."""
    bruto = str(texto or "").split("[", 1)[0]
    return " ".join(bruto.split()).rstrip(" -")


def _segundos(texto) -> int:
    """"07:30" → 27000. Célula vazia vale ZERO, como na conta da planilha.

    O Mobponto manda "HH:MM" ou "HH:MM:SS" (é o que o programa do dono lê); se
    vier data junto ("2026-09-08 07:30:00"), vale a parte da hora."""
    texto = str(texto or "").strip().replace("T", " ").split(" ")[-1]
    partes = texto.split(":")
    try:
        return (int(partes[0]) * 3600
                + (int(partes[1]) * 60 if len(partes) > 1 else 0)
                + (int(partes[2]) if len(partes) > 2 else 0))
    except (ValueError, IndexError):
        return 0


def horas_trabalhadas(horas) -> Decimal:
    """Coluna AG, em fração do dia: saída − entrada; sem saída, retorno −
    entrada; sem retorno, almoço − entrada. Tradução literal — inclusive o
    intervalo do almoço, que a fórmula não desconta."""
    i, j, k, l = (list(horas or []) + ["", "", "", ""])[:4]
    if not str(k or "").strip():
        segundos = _segundos(j) - _segundos(i)
    elif not str(l or "").strip():
        segundos = _segundos(k) - _segundos(i)
    else:
        segundos = _segundos(l) - _segundos(i)
    return Decimal(segundos) / Decimal(SEGUNDOS_DO_DIA)


def _hhmm(fracao: Decimal) -> str:
    segundos = int(fracao * SEGUNDOS_DO_DIA)
    if segundos <= 0:
        return ""
    return f"{segundos // 3600:02d}:{segundos % 3600 // 60:02d}"


def quantidade_da_planilha(tipo, contrato, vinculo, aq, presenca, falta,
                           ag: Decimal, fim_de_semana: bool) -> Decimal:
    """A coluna AJ, termo a termo. Devolve 1, 0,5 ou 0 (o "vazio")."""
    x, aa = _sem_acento(tipo), _sem_acento(contrato)
    q = _sem_acento(situacao_do_ponto(presenca))
    m = _sem_acento(situacao_do_ponto(falta))
    ah = vinculo
    extra = _sem_acento(aq) == _sem_acento(PAGAR_EXTRA)
    rpa = x == _PRESTADOR and aa == _RPA
    ctps_diaria = x == _CTPS and ah == folha_vinculo.DIARIA
    ctps_ctps = x == _CTPS and ah == folha_vinculo.CTPS
    presenca_cheia, parcial = q == _PRESENCA, q == _PRESENCA_PARCIAL
    fj, fnj = m == _FALTA_JUSTIFICADA, m == _FALTA_NAO_JUSTIFICADA

    if ((rpa and presenca_cheia and not fnj)
            or (ctps_diaria and presenca_cheia)
            or (ctps_ctps and presenca_cheia and extra and not fj)):
        return Decimal("1")
    if ((rpa and parcial and ag > LIMITE_PARCIAL)
            or (ctps_diaria and parcial and ag > LIMITE_PARCIAL)
            or (ctps_ctps and presenca_cheia and extra and fj and fim_de_semana
                and ag > LIMITE_FIM_DE_SEMANA)
            or (ctps_ctps and parcial and extra and ag > LIMITE_PARCIAL)):
        return Decimal("1")
    if ((rpa and parcial and ag < LIMITE_PARCIAL)
            or (x == _PRESTADOR and ah == folha_vinculo.DIARIA and presenca_cheia
                and fnj)
            or (ctps_diaria and parcial and ag < LIMITE_PARCIAL)
            or (ctps_ctps and presenca_cheia and extra and fj)
            or (ctps_ctps and parcial and extra and ag < LIMITE_PARCIAL)):
        return Decimal("0.5")
    return Decimal("0")


def e_rpa(cadastro: dict) -> bool:
    return (_sem_acento(cadastro.get("tipo")) == _PRESTADOR
            and _sem_acento(cadastro.get("contrato")) == _RPA)


def quantidade_do_dia(lido: dict, cadastro: dict, vinculo: str,
                      aq: str = PAGAR_DIARIA) -> tuple:
    """`(quantidade, motivo)` de um dia — a AJ com o motivo escrito para a tela."""
    data = lido.get("data")
    fim_de_semana = isinstance(data, dt.date) and data.weekday() >= 5
    ag = horas_trabalhadas(lido.get("horas"))
    qtd = quantidade_da_planilha(
        cadastro.get("tipo"), cadastro.get("contrato"), vinculo, aq,
        lido.get("presenca"), lido.get("falta"), ag, fim_de_semana)
    q = _sem_acento(situacao_do_ponto(lido.get("presenca")))
    m = _sem_acento(situacao_do_ponto(lido.get("falta")))
    horas = _hhmm(ag)
    if qtd == 1:
        if q == _PRESENCA_PARCIAL:
            return qtd, f"presença parcial com {horas or '0h'} (acima de 7h): diária integral"
        return qtd, ""
    if qtd:
        if q == _PRESENCA_PARCIAL:
            return qtd, f"presença parcial com {horas or '0h'} (abaixo de 7h): meia diária"
        if m == _FALTA_NAO_JUSTIFICADA:
            return qtd, "presença com falta não justificada: meia diária"
        return qtd, "meia diária"
    if m:
        return qtd, lido.get("falta") or "falta"
    if q:
        return qtd, f"{lido.get('presenca')}: não computado"
    return qtd, "sem presença registrada"


def _feriados(inicio, fim):
    """Os feriados do PONTO no período (04/11/2026 — uma base só de feriados; ver
    `folha_calendario`). Sem o ponto, nenhum dia é feriado, e fica no log."""
    from . import folha_calendario
    try:
        return folha_calendario.feriados_do_ponto(inicio, fim)
    except Exception:  # noqa: BLE001 — a folha segue sem o adicional de feriado
        logger.exception("Diaristas: não consegui ler os feriados do ponto")
        return None


def _e_feriado(data, obra: str, feriados, codigo_por_nome: dict) -> bool:
    """A regra do ponto: o nacional vale sempre; estadual, municipal e o da obra,
    só onde valem. A obra aqui é o CÓDIGO (o do ponto) — o casamento com a obra do
    ponto está em `FeriadosDoPonto`. `codigo_por_nome` ficou sem uso."""
    return bool(feriados and feriados.feriado(data, obra))


def adicional_do_dia(data, e_feriado: bool, acrescimos: dict = None) -> tuple:
    """Quanto se soma à diária NESTE dia, e por quê.

    ⚑ FERIADO VENCE O DIA DA SEMANA, e não soma com ele: feriado que cai no
    sábado paga o acréscimo de feriado, e só. Somar seria pagar duas vezes
    pela mesma condição.

    `acrescimos` vem de `acrescimos_configurados()`. Sem ele, valem os
    padrões — assim nenhuma chamada antiga quebra.
    """
    a = acrescimos or {"feriado": ADICIONAL_FERIADO, "sabado": ADICIONAL_SABADO,
                       "domingo": ADICIONAL_DOMINGO}
    if e_feriado:
        return a["feriado"], "feriado"
    if data.weekday() == 5:
        return a["sabado"], "sábado"
    if data.weekday() == 6:
        return a["domingo"], "domingo"
    return Decimal("0.00"), ""


def calcular_pessoa(ficha: dict, dias_lidos: list, inicio, fim,
                    valor_diaria, feriados: list, codigo_por_nome: dict,
                    obra_do_cadastro: str = "", ajuste: dict | None = None,
                    acrescimos: dict | None = None) -> dict:
    """A diária de uma pessoa no período, dia a dia. Devolve o caminho inteiro.

    `acrescimos`: os de `acrescimos_configurados()`, lidos UMA VEZ por quem chama
    (`calcular`). ⚠️ Lê-los aqui, por pessoa, eram 4 consultas ao ERP × 2 por
    pessoa — ~3.200 idas ao banco numa quinzena de 400 diaristas, e a tela levava
    uma eternidade a cada clique de filtro (dono, 10/11/2026)."""
    from . import folha_apropriacao
    from .folha_auxilio import _decidir

    ajuste = ajuste or {}
    cadastro = _cadastro_para_a_regra(ficha)
    rpa = e_rpa(cadastro)
    valor_diaria = (None if valor_diaria is None
                    else Decimal(str(valor_diaria)).quantize(CENTAVO))
    saida = {
        "cpf": ficha.get("cpf", ""), "cpf_bonito": ficha.get("cpf_bonito", ""),
        "nome": ficha.get("nome", ""), "cargo": ficha.get("cargo", ""),
        "fase": ficha.get("fase") or "", "situacao": ficha.get("situacao") or "",
        "link_pipefy": ficha.get("link_pipefy", ""),
        "tipo_contrato": ficha.get("tipo_contrato", ""),
        "data_inicio": ficha.get("data_inicio"),
        "data_admissao": ficha.get("data_admissao"),
        "obra_cadastro": obra_do_cadastro,
        "valor_diaria": valor_diaria, "dias": [],
        "quantidade": Decimal("0"), "adicionais": Decimal("0.00"),
        "valor": Decimal("0.00"), "por_obra": [], "obra": "",
        "dias_de_ctps": 0, "dias_sem_decidir": 0,
        "motivos": [], "pagar": True, "impossivel": False,
        "desligado": False,
        "vigia": None,
        "plantao": e_vigia_de_plantao(ficha),
        "sem_diaria": False,
        "ajuste_pagar": ajuste.get("pagar"),
    }
    por_obra: dict = {}
    # UMA LEITURA SÓ, antes do laço: os acréscimos não mudam no meio do mês, e
    # consultá-los por dia seria uma ida ao banco por dia de ponto de cada
    # pessoa — ~500 pessoas × 15 dias numa instância de 2 GB.
    acrescimos = acrescimos or acrescimos_configurados()
    # O vigia de plantão recebe pela regra dele (08/12/2026), mesmo que a lista
    # antiga do ERP ainda diga "VIGIA": era essa lista que o deixava sem pagamento.
    saida["vigia"] = (not saida["plantao"]) and e_vigia(ficha, acrescimos["sem_diaria"])
    for lido in sorted(dias_lidos or [], key=lambda d: d.get("data") or dt.date.min):
        data = lido.get("data")
        if not isinstance(data, dt.date) or not (inicio <= data <= fim):
            continue
        vinculo = folha_vinculo.classificar_dia(data, cadastro)
        # A coluna AQ: o prestador RPA é sempre PAGAR DIÁRIA; os outros, só no
        # dia que a AH diz DIÁRIA (§7.10.3 do docs/FOLHA_DE_PAGAMENTO.md).
        if not rpa:
            if vinculo == folha_vinculo.CTPS:
                saida["dias_de_ctps"] += 1
                continue
            if vinculo != folha_vinculo.DIARIA:
                saida["dias_sem_decidir"] += 1
                continue
        decidido = folha_apropriacao.obra_do_dia(
            lido.get("marcacoes"), lido.get("presenca", ""), lido.get("falta", ""))
        obra = decidido.get("obra") or ""
        qtd, motivo = quantidade_do_dia(lido, cadastro, vinculo)
        if qtd and saida["plantao"] and plantoes_do_dia(lido) == 2:
            qtd = Decimal("2")
            motivo = "plantão dobrado (dia e noite): 2 diárias"
        if qtd and not obra:
            obra = obra_do_cadastro
            motivo = "; ".join(x for x in (
                motivo, "obra não informada no ponto: atribuída à obra do cadastro") if x)
        feriado = _e_feriado(data, obra, feriados, codigo_por_nome)
        adicional, porque = (adicional_do_dia(data, feriado, acrescimos)
                             if qtd and not saida["plantao"] else (Decimal("0.00"), ""))
        valor = ((qtd * valor_diaria + adicional).quantize(CENTAVO)
                 if valor_diaria is not None and qtd else Decimal("0.00"))
        saida["dias"].append({
            "data": data, "obra": obra, "quantidade": qtd, "motivo": motivo,
            "adicional": adicional, "porque_adicional": porque, "valor": valor,
            "presenca": lido.get("presenca", ""),
            "horas": _hhmm(horas_trabalhadas(lido.get("horas")))
                     or lido.get("total_de_horas", ""),
            "batidas": list(zip(lido.get("horas") or [], lido.get("marcacoes") or []))})
        if qtd:
            saida["quantidade"] += qtd
            saida["adicionais"] += adicional
            saida["valor"] += valor
            alvo = por_obra.setdefault(obra or "(SEM OBRA)", {
                "obra": obra or "(SEM OBRA)", "dias": Decimal("0"),
                "valor": Decimal("0.00")})
            alvo["dias"] += qtd
            alvo["valor"] += valor
    saida["por_obra"] = sorted(por_obra.values(), key=lambda o: -o["valor"])
    saida["obra"] = saida["por_obra"][0]["obra"] if saida["por_obra"] else ""
    saida["obras"] = [o["obra"] for o in saida["por_obra"]]

    # ⚠️ DESLIGADO COM DIÁRIA RECEBE — o contrário da folha da contabilidade.
    # O dono, 02/10/2026: *"são pessoas que saíram da empresa, ou seja,
    # encerrou o contrato de trabalho formal, e eles continuaram trabalhando.
    # Então eles têm direito à diária. (…) Coloque eles no rol de pessoas que
    # serão pagas. Todavia, deixar o alerta."* A primeira versão os tirava do
    # pagamento. Agora entram, marcados como desligados, com o motivo escrito.
    if saida["situacao"] == colaboradores.SITUACAO_SAIU:
        saida["desligado"] = True
        saida["motivos"].append(
            (ficha.get("motivo") or "colaborador desligado no cadastro")
            .rstrip(".") + " — diária devida pelos dias trabalhados; confira.")
    elif saida["situacao"] == colaboradores.SITUACAO_SAINDO:
        saida["motivos"].append(ficha.get("motivo") or "em processo de desligamento.")
    if saida["vigia"]:
        saida["pagar"] = False
        saida["motivos"].append(
            "a função está na lista das que não recebem diária (ERP › Configurações › "
            "Diárias).")

    if saida["dias_sem_decidir"]:
        saida["motivos"].append(
            f"{saida['dias_sem_decidir']} dia(s) sem data de início ou admissão "
            "no cadastro — não é possível determinar se são diária.")
    # ⚠️ TRÊS SITUAÇÕES QUE A PRIMEIRA VERSÃO CHAMAVA TODAS DE "DADOS INCOMPLETOS"
    # (dono, 02/10/2026: *"continua aparecendo gente com dados incompletos"*):
    #   - SEM DIÁRIA: há dia de diária no período, mas nenhum vale diária pela
    #     regra (sem presença, falta…). Não é defeito de cadastro; a planilha pula
    #     (`AJ > 0`). Fica fora da lista sem filtro.
    #   - CADASTRO SEM DATAS: os dias não puderam ser classificados.
    #   - SEM VALOR DA DIÁRIA: há diária a pagar, mas o cadastro não diz quanto.
    # Só as duas últimas são "cadastro incompleto".
    if not saida["quantidade"]:
        saida["pagar"] = False
        if saida["dias_sem_decidir"] and not saida["dias"]:
            saida["impossivel"] = True
        else:
            saida["sem_diaria"] = True
            saida["motivos"].append(_por_que_sem_diaria(saida, cadastro))
    elif valor_diaria is None:
        saida["pagar"] = False
        saida["impossivel"] = True
        saida["motivos"].append(
            "o cadastro não informa o valor da diária. Corrija no card do Pipefy e "
            "atualize o cadastro.")
    return _decidir(saida, ajuste)


def _por_que_sem_diaria(saida: dict, cadastro: dict) -> str:
    """O motivo de quem tem dia de diária e nenhuma diária a receber."""
    com_presenca = [d for d in saida["dias"]
                    if _sem_acento(situacao_do_ponto(d.get("presenca"))).startswith(_PRESENCA)]
    if com_presenca and not e_rpa(cadastro) \
            and _sem_acento(cadastro.get("tipo")) != _CTPS:
        return ("há presença no período, mas o tipo de cadastro "
                f"({cadastro.get('tipo') or 'não informado'} / "
                f"{cadastro.get('contrato') or 'contrato não informado'}) não gera "
                "diária pela regra da planilha: somente Prestador de Serviço com "
                "contrato Autônomo (RPA), ou CTPS antes da admissão.")
    return "nenhum dia com presença que gere diária no período."


def _tipo_do_ajuste(qual: str) -> str:
    return f"{VERBA}_{qual}"


def calcular(ano: int, mes: int, qual: str = "quinzena", empresa: str = "") -> dict:
    """Os diaristas do período, com o valor de cada um e os totais.

    `empresa`: o CNPJ de admissão (`empresa_da_folha`) — recorta a lista ANTES dos
    totais; vazio = todas."""
    from . import folha_auxilio
    if qual not in PERIODOS:
        qual = "quinzena"
    ano, mes = int(ano), int(mes)
    inicio, fim = periodo(ano, mes, qual)
    base = {"empresa": "", "empresas": [],
            "ano": ano, "mes": mes, "qual": qual, "rotulo_periodo": PERIODOS[qual],
            "competencia": f"{mes:02d}/{ano}", "inicio": inicio, "fim": fim,
            "tem_ponto": False, "tem_coluna_da_diaria": colaboradores.tem_valor_diaria(),
            "pessoas": [], "sem_cadastro": [], "total": Decimal("0.00"),
            "quantos_a_pagar": 0, "por_obra": [], "fechamento": None,
            "quantos_fora": 0, "valor_fora": Decimal("0.00"), "quantos_incompletos": 0}
    carga = None
    try:
        carga = ponto.carga_para_a_folha(ano, mes)       # a base mista (21/10/2026)
    except Exception:  # noqa: BLE001
        logger.exception("Diaristas: não consegui ler a carga do ponto")
    if not carga:
        return base
    base["tem_ponto"] = True
    base["carga"] = carga

    dias_por_cpf = ponto.dias_por_cpf(ano, mes)
    # 26/11/2026: a cópia da planilha completada pelo ERP — quem foi admitido
    # (ou readmitido) pelo ERP não está na planilha (`colaboradores.para_a_folha`).
    fichas = colaboradores.para_a_folha(list(dias_por_cpf), ate=fim)
    valores = colaboradores.valores_de_diaria(list(fichas))
    for cpf, ficha in fichas.items():
        if ficha.get("origem") == "ERP":
            v = ficha.get("valor_diaria")
            valores[cpf] = Decimal(str(v)) if v is not None else None
    codigo_por_nome = colaboradores.codigos_das_obras()
    feriados = _feriados(inicio, fim)
    ajustes = folha_auxilio.ajustes_do_mes(_tipo_do_ajuste(qual), ano, mes)
    from . import folha_rateio
    regras = folha_rateio.regras_ativas_por_cpf()
    acrescimos = acrescimos_configurados()      # uma leitura para a quinzena toda

    pessoas, sem_cadastro = [], []
    for cpf, dias in dias_por_cpf.items():
        no_periodo = [d for d in dias if isinstance(d.get("data"), dt.date)
                      and inicio <= d["data"] <= fim]
        if not no_periodo:
            continue
        ficha = fichas.get(cpf)
        if not ficha:
            sem_cadastro.append({"cpf": cpf, "dias": len(no_periodo)})
            continue
        p = calcular_pessoa(
            ficha, no_periodo, inicio, fim, valores.get(cpf), feriados,
            codigo_por_nome, colaboradores.resolver_obra(ficha, codigo_por_nome),
            ajustes.get(cpf), acrescimos)
        if not p["dias"] and not p["dias_sem_decidir"]:
            continue          # só dias de CTPS: não é diarista neste período
        if regras.get(cpf):
            aplicar_regra_de_rateio(p, regras[cpf])
        pessoas.append(p)

    from . import empresa_da_folha
    base["empresa"] = empresa_da_folha.normalizar(empresa)
    pessoas, base["empresas"] = empresa_da_folha.preparar(pessoas, empresa)
    if base["empresa"]:
        # Sem cadastro não há CNPJ: só aparecem no recorte "sem CNPJ".
        sem_cadastro = sem_cadastro if base["empresa"] == empresa_da_folha.SEM_CNPJ else []

    if sem_cadastro:
        # O nome como veio do ponto: é o que permite achar a pessoa no Mobponto.
        from .db import consultar
        nomes = {**ponto.nomes_do_ponto_eletronico(ano, mes), **dict(consultar(
            "SELECT cpf, max(nome) FROM analisesps.ponto_dia "
            " WHERE carga_id = ? GROUP BY cpf", (carga["id"],)) if carga.get("id") else [])}
        for s in sem_cadastro:
            s["nome"] = nomes.get(s["cpf"], "")

    pessoas.sort(key=lambda p: (p["pagar"], (p["nome"] or "").lower()))
    a_pagar = [p for p in pessoas if p["pagar"] and p["valor"] > 0]
    por_obra: dict = {}
    for p in a_pagar:
        for o in p["por_obra"]:
            alvo = por_obra.setdefault(o["obra"], {"obra": o["obra"], "pessoas": 0,
                                                   "dias": Decimal("0"),
                                                   "total": Decimal("0.00")})
            alvo["pessoas"] += 1
            alvo["dias"] += o["dias"]
            alvo["total"] += o["valor"]
    # Os números da lateral, no mesmo desenho da folha da contabilidade: incluído,
    # fora (desmarcado à mão) e o que não pode ser pago (cadastro incompleto).
    from . import folha_lista
    fora = [p for p in pessoas if "nao_vai" in folha_lista.situacoes_da_pessoa(p)]
    base.update({
        "quantos_fora": len(fora),
        "valor_fora": sum((p["valor"] for p in fora), Decimal("0.00")),
        "quantos_incompletos": sum(1 for p in pessoas if p["impossivel"]),
    })
    base.update({
        "pessoas": pessoas, "sem_cadastro": sem_cadastro,
        "quantos": len(pessoas), "quantos_a_pagar": len(a_pagar),
        "total": sum((p["valor"] for p in a_pagar), Decimal("0.00")),
        "por_obra": sorted(por_obra.values(), key=lambda o: -o["total"]),
        "fechamento": _fechamento(ano, mes, qual, base["empresa"]),
    })
    return base


# ⚠️ O CÁLCULO GUARDADO ENTRE UM CLIQUE DE FILTRO E OUTRO (10/11/2026). O dono:
# *"clico nas obras pra filtrar mas leva uma eternidade"*. Cada caixinha marcada
# recarrega a tela, e cada recarga refazia a quinzena inteira (ponto de todos,
# cadastro, rateio) só para RECORTAR a lista. Agora a TELA usa a conta feita por
# `VALIDADE_DO_GUARDADO_S`, jogada fora em qualquer gravação do Análise de SPs
# (`web._esquecer_os_diaristas`) e no fim de toda leitura do ponto
# (`ponto.carregar`, `ponto.atualizar_pessoa`). Quem GRAVA (salvar seleção,
# fechar) continua chamando `calcular` direto, nunca o guardado.
VALIDADE_DO_GUARDADO_S = 90
_guardados: dict = {}


def calcular_guardado(ano: int, mes: int, qual: str = "quinzena", empresa: str = "") -> dict:
    import time
    chave = (int(ano), int(mes), str(qual), str(empresa or ""))
    guardado = _guardados.get(chave)
    if guardado and time.monotonic() - guardado[0] < VALIDADE_DO_GUARDADO_S:
        return guardado[1]
    resultado = calcular(ano, mes, qual, empresa)
    if len(_guardados) > 6:
        _guardados.clear()
    _guardados[chave] = (time.monotonic(), resultado)
    return resultado


def esquecer_o_guardado() -> None:
    _guardados.clear()


def aplicar_regra_de_rateio(p: dict, regra: dict) -> dict:
    """A diária de quem tem REGRA DE RATEIO ativa vai para as obras da regra,
    nos percentuais dela — como na folha da contabilidade (a regra manda sobre
    o ponto). Dono, 03/10/2026: *"o rateio das obras serve sim para alimentação
    e transporte e diaristas"*. Os dias são repartidos na mesma proporção, só
    para a apropriação; o valor de cada obra é o que paga."""
    from . import folha_rateio
    partes = folha_rateio.distribuir(p["valor"], regra.get("obras") or [])
    if not partes:
        return p
    dias = Decimal(str(p.get("quantidade") or 0))
    p["por_obra"] = sorted(
        [{"obra": x["obra"], "valor": x["valor"], "percentual": x["percentual"],
          "dias": (dias * x["percentual"] / 100).quantize(Decimal("0.01"))}
         for x in partes], key=lambda o: -o["valor"])
    p["obra"] = p["por_obra"][0]["obra"]
    p["obras"] = [o["obra"] for o in p["por_obra"]]
    p["regra"] = regra.get("nome") or ""
    return p


def _fechamento(ano: int, mes: int, qual: str, empresa: str = ""):
    from . import empresa_da_folha, folha_apropriacao_guardada as guardada
    try:
        return guardada.fechamento(ano, mes, TIPO_DO_FECHAMENTO[qual],
                                   empresa_da_folha.verba_da_empresa(VERBA, empresa))
    except Exception:  # noqa: BLE001
        logger.exception("Diaristas: não consegui ler o fechamento")
        return None


def salvar_selecao(ano: int, mes: int, qual: str, decisoes, quem: str = "") -> dict:
    """Guarda de uma vez quem vai e quem não vai ser pago — só as exceções, como
    no auxílio (`folha_auxilio.salvar_selecao`)."""
    from . import folha_auxilio
    from .db import conexao
    from .folha_rateio import so_digitos
    if not folha_auxilio._pronto():
        raise folha_auxilio.ErroDoAuxilio(
            'tabela de ajustes não encontrada no banco. Clique em "Aplicar '
            'atualizações do banco" em Configurações.')
    calculado = calcular(ano, mes, qual)
    por_cpf = {p["cpf"]: p for p in calculado["pessoas"]}
    tipo = _tipo_do_ajuste(calculado["qual"])
    gravados = limpos = 0
    ignorados = []
    with conexao() as conn:
        for item in decisoes or []:
            cpf = so_digitos((item or {}).get("cpf"))
            pessoa = por_cpf.get(cpf)
            if not pessoa:
                ignorados.append(cpf)
                continue
            querido = bool((item or {}).get("pagar"))
            if querido == bool(pessoa.get("pagar_calculado")):
                cur = conn.execute(
                    "DELETE FROM analisesps.auxilio_ajuste "
                    " WHERE tipo = ? AND ano = ? AND mes = ? AND cpf = ?",
                    (tipo, int(ano), int(mes), cpf))
                limpos += 1 if (cur.rowcount or 0) > 0 else 0
                cur.close()
                continue
            if querido and pessoa.get("impossivel"):
                ignorados.append(cpf)
                continue
            conn.execute(
                "INSERT INTO analisesps.auxilio_ajuste "
                "  (tipo, ano, mes, cpf, pagar, alterado_por) VALUES (?,?,?,?,?,?) "
                " ON CONFLICT (tipo, ano, mes, cpf) DO UPDATE SET "
                "   pagar = EXCLUDED.pagar, alterado_em = now(), "
                "   alterado_por = EXCLUDED.alterado_por",
                (tipo, int(ano), int(mes), cpf, querido, str(quem or "")[:120]))
            gravados += 1
        conn.commit()
    logger.info("Diaristas: seleção de %02d/%d (%s) salva por %s — %d exceção(ões).",
                int(mes), int(ano), qual, quem or "(sem nome)", gravados)
    return {"gravados": gravados, "limpos": limpos, "ignorados": ignorados}


def apropriado(calculado: dict) -> dict:
    """O resultado no formato que `folha_apropriacao_guardada.fechar` guarda:
    pessoa por pessoa, a diária de cada obra."""
    pessoas = []
    for p in calculado["pessoas"]:
        pessoas.append({
            "cpf": p["cpf"], "nome": p["nome"], "nome_cadastro": p["nome"],
            "fora": not (p["pagar"] and p["valor"] > 0),
            "por_obra": [{"obra": o["obra"],
                          # A tabela guarda dias inteiros; a meia diária fica no
                          # valor, que é o que paga.
                          "dias": int(o["dias"].to_integral_value()),
                          "valor": o["valor"], "origem": "ponto"}
                         for o in p["por_obra"]]})
    total = calculado["total"]
    return {"pessoas": pessoas, "total_da_folha": total,
            "total_apropriado": total, "fecha": True}


def fechar(ano: int, mes: int, qual: str, quem: str = "", empresa: str = "") -> dict:
    """Congela a diária do período, para o arquivo poder sair. `empresa`: só as
    pessoas daquele CNPJ de admissão (`empresa_da_folha`)."""
    from . import folha_apropriacao_guardada as guardada
    calculado = calcular(ano, mes, qual, empresa)
    if not calculado["tem_ponto"]:
        raise guardada.ErroDaApropriacao(
            "o ponto desta competência ainda não foi importado — não há diária para fechar.")
    if not calculado["quantos_a_pagar"]:
        raise guardada.ErroDaApropriacao("nenhum colaborador marcado para receber diária.")
    sem_obra = [p["nome"] for p in calculado["pessoas"] if p["pagar"]
                and any(o["obra"] == "(SEM OBRA)" for o in p["por_obra"])]
    if sem_obra:
        raise guardada.ErroDaApropriacao(
            "há diária sem obra (sem marcação no ponto e sem obra no cadastro): "
            + ", ".join(sem_obra[:5]) + ". Sem obra não há conta de pagamento.")
    from . import empresa_da_folha
    novo = guardada.fechar(ano, mes, TIPO_DO_FECHAMENTO[calculado["qual"]],
                           apropriado(calculado),
                           verba=empresa_da_folha.verba_da_empresa(VERBA, empresa), quem=quem)
    return {"id": novo, "pessoas": calculado["quantos_a_pagar"],
            "total": calculado["total"],
            "tipo": TIPO_DO_FECHAMENTO[calculado["qual"]]}
