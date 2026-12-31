# -*- coding: utf-8 -*-
"""
O FECHAMENTO DA FOLHA PARA A CONTABILIDADE (29/10/2026) — os relatórios e os arquivos .ps do Fortes.

O dono: *"o fechamento da folha é feito do dia 26 do mês anterior ao dia 25 do mês corrente (…) esse
período final é um fechamento, pode necessitar algum ajuste de ponto, então a gente deixa esses dias para
não ter perigo de dar errado, e a gente ter tempo de mandar com antecedência para a contabilidade."*

DOIS PEDAÇOS, porque o Fortes só aceita arquivo do mês corrente — e só do que é INTEIRO:
  · MÊS ANTERIOR (dia 26 ao fim do mês anterior): vai em planilha — as faltas (integrais e parciais) e o
    total de horas extras de cada um. *"O sistema não consegue mais lançar as faltas do mês anterior via
    arquivo, nem horas extras."*
  · MÊS CORRENTE (dia 1 ao 25): as FALTAS INTEIRAS e as HORAS EXTRAS INTEIRAS vão no arquivo .ps (dois
    arquivos: um de faltas, um de horas extras); as faltas parciais e as horas quebradas vão em planilha,
    que a contabilidade lança de outro jeito. *"Meia falta do dia, não consigo lançar. Meia hora também
    não."*
Tudo também num Excel só, com uma aba para cada parte — *"três arquivos: o relatório geral de faltas e
horas extras, e os dois arquivos"*.

AS CONTAS SÃO AS DO ESPELHO (a mesma régua do Quadro e dos relatórios): falta = dia previsto sem batida e
sem justificativa; falta parcial = o dia com batida faltando ou só meio período (vale o comprovado —
`apuracao.pares_comprovados`); atraso ou saída antecipada que passou da tolerância também é hora que
faltou, e vai junto das parciais, marcado. Hora extra = a do espelho.

ESCOLHAS DESTA PRIMEIRA VERSÃO (a confirmar com o dono — estão no HISTORICO):
  · o percentual da hora extra vem da Configuração (`hora_extra.py`): por obra, por estado ou o padrão da
    empresa, para semana, sábado, domingo e feriado — o dia vai pela obra em que a pessoa bateu nele;
  · a hora extra do mês corrente vai no .ps como o TOTAL do período por pessoa e percentual, com a data
    do último dia (25): o inteiro vai no arquivo, os minutos que sobram vão na planilha de horas quebradas
    (com `por_dia=True`, a conta é feita dia a dia);
  · quem tem BANCO DE HORAS não entra nas horas extras nem nas faltas parciais (vão para o banco); a
    falta do dia inteiro entra;
  · o ID Fortes vem do cadastro da Análise de SPs (`analisesps.colaborador.id_fortes`); sem ele, a pessoa
    fica fora do .ps e aparece na aba Conferência.

O FORMATO DO .ps (`prompt_geracao_ps.md`, do dono) é posicional: cabeçalho fixo, uma linha
`3 IIIIII EEE DDMMAAAA QQQQ` por evento e o rodapé com o total. ⚠️ Três pontos ficaram para conferir com um
arquivo real já importado: os espaços do cabeçalho, os zeros do rodapé e se a quantidade de horas é inteira
pura (`0012` = 12 h). Estão em constantes aqui embaixo, para trocar num lugar só.
"""
from __future__ import annotations

import datetime as dt
import io
import logging
import zipfile
from collections import defaultdict
from typing import Optional

from sqlalchemy.engine import Connection

from .. import db, horario
from ..erros import ErroDeValidacao
from . import apuracao, banco, competencias, hora_extra, parametros, relatorios, vigencia
from .ocorrencias import Quem

logger = logging.getLogger("ponto.fechamento")

PARAMETRO_CORTE = "fechamento.dia_corte"
# A HORA EXTRA PEQUENA DESCONSIDERADA (30/10/2026, o dono: "às vezes tem muitos dias com 2 minutos, 1 minuto, oito
# minutos, até 12 minutos (…) eu queria poder decidir se isso vai entrar ou não"): a hora extra do dia de até N
# minutos não entra no fechamento. Escolhida na tela do fechamento (e guardada para a próxima vez); 0 = tudo entra.
PARAMETRO_HE_MINIMA = "fechamento.he_minima"
# AS HORAS A MENOS ABATIDAS DAS EXTRAS (30/10/2026, o dono: "de repente o cara tem meia hora negativa e tem uma hora
# de extra, aí ele vai ficar só com meia hora de extra"): ligado, o atraso e a saída antecipada (o dia completo com
# horas a menos) do período são abatidos das horas extras do mesmo período — primeiro das de menor percentual. A falta
# parcial e a falta inteira NÃO são abatidas: continuam falta. A mesma tolerância (`he_minima`) vale para o atraso.
PARAMETRO_ABATER = "fechamento.abater_negativas"
# A PROVÁVEL BATIDA ESQUECIDA VAI PARA A CONFERÊNCIA (01/12/2026, o dono: "o provável esquecimento pode ir pra
# conferência e que seja melhor descrito no relatório"). A falta parcial com número ÍMPAR de batidas (a pessoa esteve
# na obra) não entra sozinha no desconto: vai para a aba Conferência, dizendo o que foi batido, o que faltou, quanto
# seria descontado e o que fazer. Ligado (depois de conferir), entra no desconto como antes, marcado.
PARAMETRO_DESCONTAR_ESQUECIDAS = "fechamento.descontar_esquecidas"
# 06/11/2026, a revisão da Portaria e da CLT com o dono: a tolerância foi travada em 10 MINUTOS por dia — a CLT, art. 58
# §1º, não conta as variações de até 5 min por marcação, no máximo 10 por dia; acima disso é hora devida.
# 25/11/2026, ELE DESTRAVOU, com o motivo: *"pelo volume de pessoas (…) às vezes começa a bater ponto um pouquinho mais
# cedo (…) ou fica no final da fila e bate um pouquinho depois. (…) Como são 4 batidas (…) pode gerar um acúmulo
# superior a 10 minutos, sendo que o trabalho efetivo tem acontecido nas horas normais (…) está chegando a quase 20
# minutos (…) deixa ele livre"*. Volta a ir até 120 (o de antes da trava), com o risco dito na tela e na resposta: acima
# de 10 min no dia, a lei conta o tempo todo (Súmula 366) — desconsiderar é decisão da empresa.
HE_MINIMA_MAXIMA = 120
CORTE_PADRAO = 25

EVENTO_FALTA = "001"
EVENTO_HE_100 = "003"
EVENTO_HE_50 = "006"
ROTULO_EVENTO = {"001": "Falta integral", "003": "Hora extra 100%", "004": "Hora extra 70%",
                 "005": "Hora extra 60%", "006": "Hora extra 50%"}

# ⚠️ Do exemplo do dono; conferir com um .ps real (ver o topo).
CABECALHO_PS = "07AC        PONTO     0013                                        "
RODAPE_PS_RESTO = "0000000000000000000000000000000.000000000000000.00"
FIM_DE_LINHA_PS = "\r\n"


# ---------------------------------------------------------------------------
# Os períodos
# ---------------------------------------------------------------------------
def he_minima(conn: Connection, pedida=None, por: str = "") -> int:
    """Os minutos de hora extra do dia que não entram. Com `pedida`, grava como a nova escolha."""
    if pedida is not None and str(pedida).strip() != "":
        try:
            n = int(pedida)
        except (TypeError, ValueError):
            raise ErroDeValidacao("minutos da hora extra desconsiderada ilegíveis", campo="he_minima") from None
        if not 0 <= n <= HE_MINIMA_MAXIMA:
            raise ErroDeValidacao(f"de 0 a {HE_MINIMA_MAXIMA} minutos", campo="he_minima")
        parametros.gravar(conn, PARAMETRO_HE_MINIMA, str(n), por)
        return n
    try:
        return min(HE_MINIMA_MAXIMA, max(0, int(parametros.ler(conn, PARAMETRO_HE_MINIMA, "0") or 0)))
    except (TypeError, ValueError):
        return 0


def abater_negativas(conn: Connection, pedido=None, por: str = "") -> bool:
    """Abater os atrasos das horas extras? Com `pedido`, grava como a nova escolha."""
    if pedido is not None and str(pedido).strip() != "":
        valor = str(pedido).strip().lower() in ("1", "true", "sim", "on")
        parametros.gravar(conn, PARAMETRO_ABATER, "1" if valor else "0", por)
        return valor
    return (parametros.ler(conn, PARAMETRO_ABATER, "0") or "0") == "1"


def descontar_esquecidas(conn: Connection, pedido=None, por: str = "") -> bool:
    """Descontar as prováveis batidas esquecidas? Com `pedido`, grava como a nova escolha. O padrão é NÃO."""
    if pedido is not None and str(pedido).strip() != "":
        valor = str(pedido).strip().lower() in ("1", "true", "sim", "on")
        parametros.gravar(conn, PARAMETRO_DESCONTAR_ESQUECIDAS, "1" if valor else "0", por)
        return valor
    return (parametros.ler(conn, PARAMETRO_DESCONTAR_ESQUECIDAS, "0") or "0") == "1"


_PCT_DO_EVENTO = {cod: pct for pct, cod in hora_extra.EVENTO_DO_PERCENTUAL.items()}


def abater(pool: dict, linhas: list[dict]) -> int:
    """PURA. Abate das horas extras (`pool`: {chave: minutos}, chave = evento ou (evento, data)) os minutos das
    `linhas` de atraso, em ordem; primeiro da hora extra de menor percentual. Muda os dois no lugar; devolve quanto
    abateu."""
    ordem = sorted(pool, key=lambda k: (_PCT_DO_EVENTO.get(k[0] if isinstance(k, tuple) else k, 999), str(k)))
    abatido = 0
    for ln in linhas:
        for k in ordem:
            if ln["minutos"] <= 0:
                break
            tira = min(pool[k], ln["minutos"])
            pool[k] -= tira
            ln["minutos"] -= tira
            abatido += tira
    for k in [k for k, v in pool.items() if v <= 0]:
        del pool[k]
    return abatido


def dia_de_corte(conn: Connection) -> int:
    try:
        n = int(parametros.ler(conn, PARAMETRO_CORTE, str(CORTE_PADRAO)) or CORTE_PADRAO)
    except (TypeError, ValueError):
        n = CORTE_PADRAO
    return n if 1 <= n <= 27 else CORTE_PADRAO


def periodos(competencia, corte: int = CORTE_PADRAO) -> dict:
    """PURA. A folha de `competencia` (o mês da folha): o pedaço do mês anterior (do dia seguinte ao corte
    ao fim do mês) e o do mês corrente (do dia 1 ao corte)."""
    comp = competencias.primeiro_dia(competencia)
    fim_anterior = comp - dt.timedelta(days=1)
    return {"competencia": comp,
            "anterior": (fim_anterior.replace(day=corte + 1), fim_anterior),
            "corrente": (comp, comp.replace(day=corte))}


# ---------------------------------------------------------------------------
# Regras puras
# ---------------------------------------------------------------------------
def obra_do_dia(d: dict, da_pessoa: Optional[str]) -> Optional[str]:
    """PURA. A obra em que a pessoa bateu no dia (a da primeira batida); sem batida, a que o espelho deu ao dia (a
    do dia com batida mais perto — 31/10/2026); sem nenhuma, a do cadastro."""
    return (next((b.get("obra") for b in d.get("batidas") or [] if b.get("obra")), None)
            or d.get("obra_do_dia") or da_pessoa)


def evento_da_hora_extra(d: dict, cfg: Optional[dict] = None, obra: Optional[str] = None,
                         uf: Optional[str] = None) -> str:
    """PURA. O evento do Fortes pelo percentual da regra (da obra, do estado ou o padrão — `hora_extra`)."""
    cfg = cfg or {"padrao": dict(hora_extra.PADRAO), "uf": {}, "obra": {}}
    # o feriado compensado da 12x36 (art. 59-A) não paga o percentual de feriado: a extra é a do dia comum
    feriado = None if d.get("feriado_compensado") else d.get("feriado")
    pct = hora_extra.percentual_do_dia(cfg, dt.date.fromisoformat(d["data"]), feriado, obra, uf)
    return hora_extra.EVENTO_DO_PERCENTUAL[pct]


def tem_banco(p: dict) -> bool:
    """O banco de 6 ou 12 meses: a hora extra e as horas a menos vão para o saldo. Desde 30/11/2026 a "compensação
    no mês" NÃO é banco aqui — ela se acerta dentro do próprio pedaço do mês (`compensa_no_mes`)."""
    return banco.tem_banco(p.get("regime_banco"))


def compensa_no_mes(p: dict) -> bool:
    return p.get("regime_banco") == "COMPENSACAO_MENSAL"


# A FALTA PARCIAL DITA PELO NOME (01/12/2026, o dono, no relatório de faltas parciais: "Falta parcial 4h06 07:01
# 11:54 — gostaria de ter a informação Falta parcial (manhã) ou (tarde)"; e, em "5h06 11:52 13:02 16:54" e "3h09
# 07:01 11:51 15:52": "existe uma grande chance dessa pessoa não ter faltado e apenas ter sido esquecido").
# O PERÍODO: o da escala que ficou sem uma das pontas batidas (a manhã começa antes do meio-dia, a tarde antes das
# 18h, o resto é noite). A BATIDA ESQUECIDA: número ÍMPAR de batidas — uma entrada sem saída (ou o contrário) não
# acontece de verdade; a pessoa esteve lá e faltou bater. Com número par (07:01 11:54), pode ser meia falta de
# verdade: fica só o período, sem o destaque.
AVISO_ESQUECIDA = "Provável batida esquecida (número ímpar de batidas: a pessoa esteve na obra) — conferido e descontado"


def _periodo_do_horario(hora: str) -> str:
    try:
        h = int(str(hora)[:2])
    except ValueError:
        return ""
    return "manhã" if h < 12 else "tarde" if h < 18 else "noite"


def detalhe_da_parcial(d: dict) -> dict:
    """PURA. {"periodo": "manhã" | "tarde" | "noite" | "manhã e tarde" | "dia todo" | "", "esquecida": bool,
    "batidas_validas": n} do dia de falta parcial (o espelho do dia: `previstas`, `faltando`, `batidas`)."""
    previstas = d.get("previstas") or []
    validas = [b for b in d.get("batidas") or [] if not b.get("desconsiderada") and b.get("status") != "REJEITADA"]
    esquecida = len(validas) % 2 == 1
    periodo = ""
    if len(previstas) >= 4 and len(previstas) % 2 == 0:
        indice = {x.get("rotulo"): i for i, x in enumerate(previstas)}
        sem_prova = sorted({indice[f["rotulo"]] // 2 for f in d.get("faltando") or [] if f.get("rotulo") in indice})
        if sem_prova and len(sem_prova) == len(previstas) // 2:
            periodo = "dia todo"
        elif sem_prova:
            nomes = []
            for i in sem_prova:
                n = _periodo_do_horario(previstas[2 * i].get("hora"))
                if n and n not in nomes:
                    nomes.append(n)
            periodo = " e ".join(nomes)
    return {"periodo": periodo, "esquecida": esquecida, "batidas_validas": len(validas)}


def _lista_br(itens: list[str]) -> str:
    itens = [i for i in itens if i]
    return itens[0] if len(itens) == 1 else ", ".join(itens[:-1]) + " e " + itens[-1] if itens else ""


def descricao_da_esquecida(d: dict) -> str:
    """PURA. O que foi batido e o que faltou bater, em português: "bateu só 07:05 (1 batida); faltou bater a saída
    para o intervalo, a volta do intervalo e a saída"."""
    validas = [b["hora"] for b in d.get("batidas") or [] if not b.get("desconsiderada") and b.get("status") != "REJEITADA"]
    faltou = [f"a {str(f.get('rotulo') or '').lower()}" for f in d.get("faltando") or [] if f.get("rotulo")]
    texto = f"bateu só {_lista_br(validas)} ({len(validas)} batida{'s' if len(validas) != 1 else ''})"
    return texto + (f"; faltou bater {_lista_br(faltou)}" if faltou else "")


def rotulo_da_parcial(det: dict) -> str:
    return "Falta parcial" + (f" ({det['periodo']})" if det.get("periodo") else "")


def falta_do_dia(d: dict) -> Optional[dict]:
    """PURA. A falta do dia, se houver: {tipo, minutos}. Integral = o dia previsto sem batida; parcial = o
    dia com batida faltando ou meio período; atraso/saída = dia completo com débito além da tolerância."""
    if d.get("ocorrencia"):
        return None
    s = d.get("situacao")
    if s == "FALTA":
        return {"tipo": "INTEGRAL", "rotulo": "Falta integral", "minutos": d.get("previsto") or 0}
    if s in apuracao.SITUACOES_PARCIAIS and d.get("debito"):
        det = detalhe_da_parcial(d)
        return {"tipo": "PARCIAL", "rotulo": rotulo_da_parcial(det), "minutos": d["debito"],
                "periodo": det["periodo"], "esquecida": det["esquecida"]}
    if s == "OK" and d.get("debito"):
        return {"tipo": "ATRASO", "rotulo": "Atraso ou saída antecipada", "minutos": d["debito"]}
    return None


def hhmm(minutos: int) -> str:
    m = int(minutos or 0)
    return f"{m // 60}:{m % 60:02d}"


def id_fortes_ok(valor) -> tuple[Optional[str], Optional[str]]:
    """PURA. (id com 6 dígitos, None) ou (None, motivo)."""
    digitos = "".join(ch for ch in str(valor or "") if ch.isdigit())
    if not digitos or int(digitos) == 0:
        return None, "ID Fortes ausente"
    digitos = digitos.lstrip("0") or "0"
    if len(digitos) > 6:
        return None, f"ID Fortes com mais de 6 dígitos ({digitos})"
    return digitos.zfill(6), None


def linha_ps(id_fortes6: str, evento: str, data: dt.date, quantidade: int) -> str:
    """PURA. `3IIIIIIEEEDDMMAAAAQQQQ`."""
    if not 0 < int(quantidade) <= 9999:
        raise ValueError("quantidade fora de 1 a 9999")
    return f"3{id_fortes6}{evento}{data:%d%m%Y}{int(quantidade):04d}"


# ---------------------------------------------------------------------------
# ⚑ AS HORAS EXTRAS DO MÊS EM HORA CENTESIMAL (30/12/2026). A contabilidade
# (DRE) orientou: em vez de um .ps de horas inteiras por dia e uma planilha das
# quebradas, um arquivo só, com o TOTAL DO MÊS por pessoa e evento, em hora
# centesimal (3h50 = 3,83), nos eventos próprios dela (a tabela "horas
# quebradas" que o dono mandou): 060 = 50%, 061 = 100%, 062 = 60%, 064 = 70%.
# O dono: *"Vamos colocar aí horas extras do mês. E gerar esse arquivo aí."*
# Os arquivos antigos ficam até a contabilidade confirmar (decisão dele de
# eliminar "depois").
#
# O registro, do exemplo da contabilidade: `1IIIIIIEEEHHHHHHH.HHVVVVVVVVVVVV.VV`
# (tipo 1, ID Fortes, evento, horas com 2 casas em 10, valor em 15 — vai zero,
# o Fortes calcula). O rodapé: Z, quantidade, soma das horas, soma dos valores
# e um terceiro total que o exemplo traz (14000.00) e ninguém explicou — vai
# zero até a contabilidade dizer o que é.
# ---------------------------------------------------------------------------
EVENTO_CENTESIMAL = {"006": "060", "003": "061", "005": "062", "004": "064"}
CABECALHO_PS_MES = CABECALHO_PS


def horas_centesimais(minutos: int) -> float:
    """PURA. 230 min → 3.83 (arredondado em 2 casas)."""
    return round(int(minutos) / 60 + 1e-9, 2)


def linha_ps_centesimal(id_fortes6: str, evento: str, minutos: int) -> str:
    """PURA. O total do mês de uma pessoa num evento, em hora centesimal."""
    ev = EVENTO_CENTESIMAL.get(evento, evento)
    return f"1{id_fortes6}{ev}{horas_centesimais(minutos):010.2f}{0:015.2f}"


def arquivo_ps_mes(linhas: list[str]) -> bytes:
    """PURA. Cabeçalho, as linhas e o rodapé com a soma das horas."""
    soma = round(sum(float(l[10:20]) for l in linhas), 2)
    rodape = f"Z{len(linhas):05d}{soma:015.2f}{0:015.2f}{0:015.2f}"
    corpo = [CABECALHO_PS_MES, *linhas, rodape]
    return (FIM_DE_LINHA_PS.join(corpo) + FIM_DE_LINHA_PS).encode("ascii")


def arquivo_ps(linhas: list[str]) -> bytes:
    """PURA. Cabeçalho, as linhas e o rodapé com o total."""
    corpo = [CABECALHO_PS, *linhas, f"Z{len(linhas):05d}{RODAPE_PS_RESTO}"]
    return (FIM_DE_LINHA_PS.join(corpo) + FIM_DE_LINHA_PS).encode("ascii")


# ---------------------------------------------------------------------------
# A conta
# ---------------------------------------------------------------------------
def _ids_fortes(conn: Connection, cpfs: list[str]) -> dict[str, str]:
    if not cpfs or not db.tem_coluna_em(conn, "analisesps", "colaborador", "id_fortes"):
        return {}
    return {r["cpf"]: r["id_fortes"] for r in db.todos(
        conn, "SELECT cpf, id_fortes FROM analisesps.colaborador WHERE cpf = ANY(:c)", c=cpfs)}


def _so_digitos(cpf) -> str:
    return "".join(ch for ch in str(cpf or "") if ch.isdigit())


def montar(conn: Connection, quem: Quem, competencia, filtros: Optional[dict] = None, *, por_dia: bool = False,
           minima: Optional[int] = None, abate: Optional[bool] = None, calendario_todos: bool = False,
           esquecidas: Optional[bool] = None) -> dict:
    corte = dia_de_corte(conn)
    minima = he_minima(conn) if minima is None else int(minima)
    abate = abater_negativas(conn) if abate is None else bool(abate)
    desconta_esquecidas = descontar_esquecidas(conn) if esquecidas is None else bool(esquecidas)
    per = periodos(competencia, corte)
    (ai, af), (ci, cf) = per["anterior"], per["corrente"]
    vale = vigencia.inicio(conn)
    if not relatorios._uma_por_vez.acquire(blocking=False):
        raise relatorios.Ocupado("outro relatório está sendo montado agora — tente de novo em instantes")
    try:
        # quem não bate ponto fica fora. O padrão continua só CTPS (29/10/2026, `relatorios.conta_horas`); desde
        # 25/11/2026 dá para ver os prestadores e escolher a empresa (o dono: "quero que seja exibido mesmo o prestador
        # ou a pessoa de outra empresa (…) ele é uma espécie de calendário (…) bem livre para eu visualizar") — mas
        # os arquivos .ps, que vão para a folha da contabilidade, continuam SÓ com quem tem carteira (`vai_ao_ps`).
        pessoas = [p for p in relatorios.recorte(conn, quem, "fechamento", ai, cf, filtros or {})
                   if p.get("ativo_no_ponto", True)]
        inicio = max(ai, vale)
        espelhos = list(relatorios._espelhos(conn, pessoas, inicio, cf)) if cf >= inicio else []
    finally:
        relatorios._uma_por_vez.release()
    fortes = _ids_fortes(conn, [_so_digitos(p.get("cpf")) for p in pessoas])
    cfg = hora_extra.ler(conn)
    from . import cadastros
    obras = {str(o["codigo"]).upper(): o for o in cadastros.listar_obras(conn, so_ativas=False) if o.get("codigo")}

    r = {k: [] for k in ("ant_faltas", "ant_extras", "ant_extras_dias", "cor_faltas_integrais",
                         "cor_faltas_parciais", "cor_extras_integrais", "cor_extras_quebradas", "conferencia",
                         "he_dias", "neg_dias", "abatimentos", "fora_ciclo", "sem_id_fortes")}
    trab_dias: list[dict] = []
    # O FERIADO NO CABEÇALHO (25/11/2026, o dono: "deveria ter alguma cor também no dia que for feriado"): o
    # feriado de cada dia, na obra daquele dia — o mesmo que o espelho de cada pessoa usou (estadual e municipal
    # dependem da obra). {obra: {iso: nome}}
    feriados_por_obra: dict[str, dict[str, str]] = defaultdict(dict)
    ps_faltas, ps_extras = defaultdict(int), defaultdict(int)
    ps_extras_mes: dict[tuple, int] = defaultdict(int)   # (id Fortes, evento) → minutos do mês corrente
    pequenas: list[int] = []
    pequenas_neg: list[int] = []
    # os lançamentos do banco que vão para a folha (30/11/2026): o PAGAMENTO (inclusive o do crédito vencido) é hora
    # extra; o DESCONTO, hora descontada — lidos de uma vez, de quem tem banco
    do_banco: dict[int, list[dict]] = defaultdict(list)
    com_banco = [int(p["id"]) for p, _ in espelhos if tem_banco(p)]
    if com_banco:
        for l in db.todos(conn, """
                SELECT colaborador_id, data, minutos, tipo, descricao FROM ponto.banco_lancamentos
                 WHERE tipo IN ('PAGAMENTO', 'DESCONTO') AND data BETWEEN :i AND :f AND colaborador_id = ANY(:c)
                 ORDER BY data, id""", i=ai, f=cf, c=com_banco):
            do_banco[int(l["colaborador_id"])].append(dict(l))
    for p, esp in espelhos:
        base = relatorios._base(p)
        vai_ao_ps = relatorios.conta_horas(p)          # o prestador aparece no calendário, não no .ps da folha
        cpf = _so_digitos(p.get("cpf"))
        idf, sem_id = id_fortes_ok(fortes.get(cpf))
        base = {**base, "cpf": cpf, "id_fortes": idf or ""}
        banco_de_horas = tem_banco(p)
        compensa = compensa_no_mes(p)
        if banco.acordo_pendente(p):
            r["conferencia"].append({**base, "aviso": "banco de horas SEM o acordo assinado anexado — anexe em Pessoas › "
                                                         "Banco de horas", "tipo": "BANCO_SEM_ACORDO"})
        if p.get("no_registro") and not (p.get("tipo_cadastro") or "").strip():
            r["conferencia"].append({**base, "aviso": "a coluna \"Tipo\" (D) da planilha está vazia — entrou como CTPS; "
                                                         "confira o cadastro"})
        if p.get("situacao") == "AFASTADO":
            r["conferencia"].append({**base, "aviso": "afastada no cadastro — confira se as faltas não são do "
                                                         "afastamento (lance a licença, se for)"})
        he_ant, he_cor = defaultdict(int), defaultdict(int)
        atrasos_ant, atrasos_cor = [], []
        devendo_ant, devendo_cor = [], []        # atraso, saída antes e falta parcial: as horas que a pessoa deve
        teve_algo = False
        for d in esp["dias"]:
            dia = dt.date.fromisoformat(d["data"])
            anterior = ai <= dia <= af
            corrente = ci <= dia <= cf
            if not (anterior or corrente):
                continue
            if d.get("feriado"):
                obf_ = obra_do_dia(d, p.get("obra_codigo"))
                feriados_por_obra[str(obf_).upper() if obf_ else ""][d["data"]] = d["feriado"]
            # o dia com batida incluída por ajuste aprovado (25/11/2026): marcado no calendário, para ver onde
            # ele foi parar — a obra do dia é a da batida, e a do ajuste é a que o pedido disse
            ajustado = any(b.get("status") == "AJUSTADA" for b in d.get("batidas") or [])
            if d.get("compensacao_a_cumprir"):
                # a folga já está abonada, mas o dia trabalhado ainda não chegou: se não cumprir, vira falta
                r["conferencia"].append({**base, "aviso": f"folga compensatória em {_br(d['data'])} ainda a cumprir — "
                                                             f"o dia trabalhado é {_br(d['compensacao_a_cumprir'])}; "
                                                             "se não for cumprido, a folga vira falta"})
            if "FORA_DO_CICLO" in (d.get("alertas") or []) and not d.get("compensacao"):
                # para o resumo do WhatsApp (31/10/2026): a noite fora do ciclo, por obra
                obf = obra_do_dia(d, p.get("obra_codigo"))
                obf = str(obf).upper() if obf else ""
                r["fora_ciclo"].append({**base, "data": d["data"], "obra_do_dia": obf,
                                        "obra_nome": (obras.get(obf) or {}).get("nome") or "",
                                        "minutos": d.get("extra") or d.get("trabalhado") or 0})
            if "FORA_DO_CICLO" in (d.get("alertas") or []):
                # o 12x36 automático (30/10/2026): a noite fora do ciclo pede a decisão do DP
                r["conferencia"].append({**base, "aviso": f"trabalhou em {_br(d['data'])}, noite de folga do ciclo 12x36 — "
                                                             "troca de plantão: lance a compensação (a folga e o dia "
                                                             "trabalhado); extra: deixe como está; o ciclo mudou: dê a "
                                                             "escala de novo a partir desse dia"})
            f = falta_do_dia(d)
            # o atraso pequeno (até a mesma tolerância da hora extra) não entra (30/10/2026)
            atraso_pequeno = bool(f and f["tipo"] == "ATRASO" and minima and f["minutos"] <= minima)
            if f:
                # as horas a menos, no calendário da supervisão (30/10/2026: "os dias com hora negativa não estão
                # aparecendo"): todas, inclusive as de quem tem banco e as pequenas (marcadas)
                obn = obra_do_dia(d, p.get("obra_codigo"))
                obn = str(obn).upper() if obn else ""
                r["neg_dias"].append({**base, "data": d["data"], "obra_do_dia": obn,
                                      "obra_nome": (obras.get(obn) or {}).get("nome") or "", "minutos": f["minutos"],
                                      "tipo": f["tipo"], "rotulo": f["rotulo"], "banco": banco_de_horas,
                                      "desconsiderada": atraso_pequeno, "ajustado": ajustado,
                                      # para o resumo do WhatsApp (31/10/2026): o que foi batido e quantas faltaram
                                      "batidas": " ".join(b["hora"] for b in d.get("batidas") or []),
                                      "faltam": len(d.get("faltando") or []),
                                      "periodo": f.get("periodo") or "", "esquecida": bool(f.get("esquecida"))})
            if (d.get("trabalhado") or 0) > 0 and not f and not (d.get("extra") or d.get("extra_negada")):
                # o dia trabalhado sem hora a mais nem a menos (30/10/2026, o dono: "nos dias em que não há, mesmo
                # que tenha tido batida, fica vazio"): um ✓ no calendário da supervisão
                obt = obra_do_dia(d, p.get("obra_codigo"))
                obt = str(obt).upper() if obt else ""
                trab_dias.append({**base, "data": d["data"], "obra_do_dia": obt,
                                  "obra_nome": (obras.get(obt) or {}).get("nome") or "",
                                  "minutos": d.get("trabalhado") or 0, "banco": banco_de_horas,
                                  "ajustado": ajustado})
            if atraso_pequeno and not banco_de_horas:
                pequenas_neg.append(f["minutos"])
                f = None
            if f and banco_de_horas and f["tipo"] != "INTEGRAL":
                f = None                     # vai para o banco de horas
            if f and f.get("esquecida") and not desconta_esquecidas:
                r["conferencia"].append({**base, "tipo": "BATIDA_ESQUECIDA", "data": d["data"], "esquecida": True, "aviso": (
                    f"⏱️ PROVÁVEL BATIDA ESQUECIDA em {_br(d['data'])} ({d.get('dia_semana') or ''}) — NÃO DESCONTADA: "
                    f"{descricao_da_esquecida(d)}. Número ímpar de batidas: a pessoa esteve na obra. Sem conferir, "
                    f"seriam {hhmm(f['minutos'])} de {f['rotulo'][0].lower()}{f['rotulo'][1:]}. "
                    "Trabalhou: peça o ajuste com o horário real (a falta some). Faltou de verdade: marque "
                    "“Descontar também as prováveis batidas esquecidas” e monte o fechamento de novo.")})
                f = None
            if f:
                teve_algo = True
                linha = {**base, "data": d["data"], "dia_semana": d.get("dia_semana"), "tipo": f["rotulo"],
                         "minutos": f["minutos"], "previsto": d.get("previsto") or 0,
                         "batidas": " ".join(b["hora"] for b in d.get("batidas") or []),
                         "esquecida": bool(f.get("esquecida"))}
                if f["tipo"] == "ATRASO":
                    (atrasos_ant if anterior else atrasos_cor).append(linha)
                if f["tipo"] != "INTEGRAL":
                    (devendo_ant if anterior else devendo_cor).append(linha)
                if anterior:
                    r["ant_faltas"].append(linha)
                elif f["tipo"] == "INTEGRAL":
                    r["cor_faltas_integrais"].append(linha)
                    if idf and vai_ao_ps:
                        ps_faltas[(idf, EVENTO_FALTA, dia)] += 1
                else:
                    r["cor_faltas_parciais"].append(linha)
            # domingo e feriado de quem tem banco (30/11/2026): a hora extra vai para a folha, não para o banco
            banco_dia = banco_de_horas and not banco.vai_para_a_folha(d)
            if d.get("extra") or d.get("extra_negada"):
                # para a supervisão conferir (29/10/2026): toda hora extra do dia, na obra em que foi feita —
                # inclusive a de quem tem banco de horas (marcada) e a negada na conferência (marcada, fora
                # das contas: o espelho já a zerou)
                ob = obra_do_dia(d, p.get("obra_codigo"))
                ob_up = str(ob).upper() if ob else None
                ev_sup = evento_da_hora_extra(d, cfg, ob_up, (obras.get(ob_up) or {}).get("uf"))
                negada = d.get("he_negada")
                r["he_dias"].append({**base, "data": d["data"], "obra_do_dia": ob_up or "",
                                     "obra_nome": (obras.get(ob_up) or {}).get("nome") or "",
                                     "minutos": d.get("extra") or d.get("extra_negada") or 0, "evento": ev_sup,
                                     "banco": banco_dia, "negada": bool(not d.get("extra") and negada),
                                     "desconsiderada": bool(d.get("extra") and d["extra"] <= minima),
                                     "negada_motivo": (negada or {}).get("motivo"), "ajustado": ajustado,
                                     "negada_por": (negada or {}).get("por")})
            if d.get("extra") and d["extra"] <= minima and not banco_dia:
                pequenas.append(d["extra"])          # a hora extra pequena desconsiderada: fora das contas
            elif d.get("extra") and not banco_dia:
                teve_algo = True
                ev = ev_sup
                if anterior:
                    he_ant[ev] += d["extra"]
                    r["ant_extras_dias"].append({**base, "data": d["data"], "dia_semana": d.get("dia_semana"),
                                                 "evento": ev, "rotulo": ROTULO_EVENTO[ev], "minutos": d["extra"],
                                                 "feriado": d.get("feriado") or ""})
                else:
                    he_cor[(ev, dia if por_dia else cf)] += d["extra"]
        if compensa:
            # A COMPENSAÇÃO NO MÊS (CLT art. 59, §6º; 30/11/2026): as horas a menos (atraso, saída antes e falta
            # parcial) saem das extras do MESMO pedaço do mês — o anterior (26 a 31) e o corrente (1 a 25) são meses
            # diferentes. O que sobra de extra é pago; o que sobra devendo é descontado. Antes a sobra sumia.
            for periodo, pool, devendo in (("anterior", he_ant, devendo_ant), ("corrente", he_cor, devendo_cor)):
                tirou = abater(pool, devendo)
                if tirou:
                    r["abatimentos"].append({**base, "periodo": periodo, "minutos": tirou, "motivo": "compensação no mês"})
        elif abate and not banco_de_horas:
            for periodo, pool, linhas_atraso in (("anterior", he_ant, atrasos_ant), ("corrente", he_cor, atrasos_cor)):
                tirou = abater(pool, linhas_atraso)
                if tirou:
                    r["abatimentos"].append({**base, "periodo": periodo, "minutos": tirou})
        if banco_de_horas:
            obra_p = str(p.get("obra_codigo") or "").upper() or None
            regra, _ = hora_extra.regra_de(cfg, obra_p, (obras.get(obra_p) or {}).get("uf"))
            ev_banco = hora_extra.EVENTO_DO_PERCENTUAL[regra["semana"]]
            for l in do_banco.get(int(p["id"]), []):
                anterior = ai <= l["data"] <= af
                if l["tipo"] == "PAGAMENTO" and l["minutos"] < 0:
                    # o pagamento do banco (o do crédito vencido também) vai como hora extra de dia útil
                    teve_algo = True
                    minutos = -int(l["minutos"])
                    if anterior:
                        he_ant[ev_banco] += minutos
                        r["ant_extras_dias"].append({**base, "data": l["data"].isoformat(),
                                                     "dia_semana": "", "evento": ev_banco,
                                                     "rotulo": ROTULO_EVENTO[ev_banco] + " (pagamento do banco)",
                                                     "minutos": minutos, "feriado": ""})
                    else:
                        he_cor[(ev_banco, l["data"] if por_dia else cf)] += minutos
                    r["conferencia"].append({**base, "aviso": f"pagamento do banco de horas em {_br(l['data'].isoformat())}: "
                                             f"{hhmm(minutos)} vão como {ROTULO_EVENTO[ev_banco].lower()} — "
                                             f"{l.get('descricao') or ''}", "tipo": "BANCO_PAGAMENTO"})
                elif l["tipo"] == "DESCONTO" and l["minutos"] > 0:
                    teve_algo = True
                    linha = {**base, "data": l["data"].isoformat(), "dia_semana": "",
                             "tipo": "Desconto do banco de horas", "minutos": int(l["minutos"]), "previsto": 0,
                             "batidas": ""}
                    (r["ant_faltas"] if anterior else r["cor_faltas_parciais"]).append(linha)
            # QUEM SAI COM SALDO (30/11/2026): o banco se acerta na rescisão
            saida = p.get("demissao")
            if saida and not isinstance(saida, dt.date):
                saida = dt.date.fromisoformat(str(saida)[:10])
            if saida and ai <= saida <= cf + dt.timedelta(days=31):
                sb = banco.saldo(conn, int(p["id"]), ate=min(saida, horario.hoje() - dt.timedelta(days=1)))
                if sb["saldo"]:
                    r["conferencia"].append({**base, "tipo": "BANCO_RESCISAO", "aviso": (
                        f"sai em {saida:%d/%m/%Y} com {hhmm(abs(sb['saldo']))} "
                        + ("A FAVOR no banco de horas — pagar na rescisão como hora extra" if sb["saldo"] > 0
                           else "DEVENDO no banco de horas — descontar na rescisão, se o acordo permitir"))})
        # HORA EXTRA DE QUEM ESTÁ DEVENDO HORAS (06/11/2026, o dono: "o DP não pode, não deve pagar horas extras
        # quando a pessoa está devendo"): no mesmo período, sobrou hora extra E hora a menos (depois do abatimento,
        # se ligado) — pode ser uma compensação de horas combinada e não lançada.
        if not banco_de_horas:
            for nome, pool, devendo in (("mês anterior", he_ant, devendo_ant), ("mês corrente", he_cor, devendo_cor)):
                extra_min, deve_min = sum(pool.values()), sum(x["minutos"] for x in devendo)
                if extra_min > 0 and deve_min > 0:
                    dias = ", ".join(_br(x["data"]) for x in devendo[:4]) + ("…" if len(devendo) > 4 else "")
                    r["conferencia"].append({**base, "aviso": f"hora extra com horas devendo no {nome}: {hhmm(extra_min)} "
                                             f"de extra e {hhmm(deve_min)} a menos ({dias}) — se foi combinado "
                                             "compensar, lance a Compensação de horas antes de pagar a extra",
                                             "tipo": "EXTRA_COM_DEBITO", "extra": extra_min, "devendo": deve_min})
        if he_ant:
            r["ant_extras"].append({**base, **{f"he{pct}": he_ant.get(cod, 0) for pct, cod in
                                               hora_extra.EVENTO_DO_PERCENTUAL.items()},
                                    "minutos": sum(he_ant.values())})
        for (ev, data), minutos in sorted(he_cor.items()):
            if idf and vai_ao_ps:
                ps_extras_mes[(idf, ev)] += minutos
            inteiras, resto = divmod(minutos, 60)
            comum = {**base, "evento": ev, "rotulo": ROTULO_EVENTO[ev], "data": data.isoformat(), "minutos_total": minutos}
            if inteiras:
                r["cor_extras_integrais"].append({**comum, "horas": inteiras})
                if idf and vai_ao_ps:
                    ps_extras[(idf, ev, data)] += inteiras
            if resto:
                r["cor_extras_quebradas"].append({**comum, "minutos": resto})
        if teve_algo and banco_de_horas:
            r["conferencia"].append({**base, "aviso": "tem banco de horas: as horas extras e as faltas parciais "
                                                         "ficaram fora (vão para o banco); a falta integral, a hora "
                                                         "extra de domingo e feriado e os pagamentos e descontos "
                                                         "lançados no banco entram"})
        # ⚑ 30/12/2026 — quem iria a um .ps e não tem código fica numa lista própria: a tela abre o quadro para
        # gravar o código ali mesmo, antes de baixar (o dono: "um bloqueio, um alerta para a inserção do código fortes")
        if sem_id and vai_ao_ps and (any(x["cpf"] == cpf for x in r["cor_faltas_integrais"])
                                     or any(m > 0 for m in he_cor.values())):
            r["sem_id_fortes"].append({**base, "motivo": sem_id, "codigo_atual": str(fortes.get(cpf) or ""),
                                       "faltas": sum(1 for x in r["cor_faltas_integrais"] if x["cpf"] == cpf),
                                       "extras_minutos": sum(he_cor.values())})
        if sem_id and vai_ao_ps and (any(x["cpf"] == cpf for x in r["cor_faltas_integrais"])
                       or any(x["cpf"] == cpf for x in r["cor_extras_integrais"])):
            r["conferencia"].append({**base, "aviso": f"IGNORADA no arquivo .ps — {sem_id}; lance à mão ou "
                                                         "corrija o ID Fortes na Análise de SPs"})

    # a troca de plantão identificada sozinha (31/10/2026, trocas.py): para o DP confirmar antes de fechar
    from . import trocas
    por_id = {int(p["id"]): p for p, _ in espelhos}
    for t in trocas.detectar({int(p["id"]): esp for p, esp in espelhos}):
        for eu, outro in ((t["a"], t["b"]), (t["b"], t["a"])):
            r["conferencia"].append({**relatorios._base(por_id[eu["id"]]),
                                     "aviso": f"troca de plantão provável com {outro['nome']}: trabalhou a noite de "
                                              f"{_br(eu['cobriu'])} (do colega) e o colega a de {_br(eu['deixou'])} (dele) "
                                              "— confirme na janela da pessoa › Espelho do mês"})
    # o atraso todo abatido sai da planilha de atrasos (o que sobrou fica, para descontar)
    for chave in ("ant_faltas", "cor_faltas_parciais"):
        r[chave] = [x for x in r[chave] if x["minutos"] > 0]
    # o ✓ do dia trabalhado: só de quem já está no calendário (tem hora a mais ou a menos no período) — o calendário
    # é das horas extras; sem isto, entraria todo mundo que trabalhou
    # O CALENDÁRIO GERAL (31/10/2026, o dono: "só aparece o que tem hora extra. E se quisermos ver o calendário
    # geral, com ou sem hora, não tem como"): com `calendario_todos`, entra também quem só trabalhou no horário.
    no_calendario = {x["colaborador_id"] for x in r["he_dias"] + r["neg_dias"]}
    r["trab_dias"] = trab_dias if calendario_todos else [x for x in trab_dias if x["colaborador_id"] in no_calendario]
    r["calendario_todos"] = bool(calendario_todos)
    # A EMPRESA DE CADA OBRA (25/11/2026, o dono: "se eu estou colocando aqui uma determinada empresa, ele lista
    # primeiro as obras dessa empresa (…) ao final, ele faz o complemento"): o calendário põe primeiro as obras da
    # empresa escolhida e, depois, as obras de outras empresas em que o pessoal dela trabalhou.
    usadas = {x["obra_do_dia"] for x in r["he_dias"] + r["neg_dias"] + r["trab_dias"] if x.get("obra_do_dia")}
    obra_empresa, nomes_empresas = _empresas_das_obras(conn, usadas)
    try:
        empresa = int((filtros or {}).get("empresa") or 0) or None
    except (TypeError, ValueError):
        empresa = None
    if empresa and str(empresa) not in nomes_empresas:
        nomes_empresas.update(_nomes_de_empresas(conn, [empresa]))
    linhas_faltas = [linha_ps(i, e, d, q) for (i, e, d), q in sorted(ps_faltas.items(), key=lambda x: (x[0][0], x[0][2]))]
    linhas_extras = [linha_ps(i, e, d, min(q, 9999)) for (i, e, d), q in
                     sorted(ps_extras.items(), key=lambda x: (x[0][0], x[0][2], x[0][1]))]
    for chave in ("ant_faltas", "ant_extras_dias", "cor_faltas_integrais", "cor_faltas_parciais",
                  "cor_extras_integrais", "cor_extras_quebradas"):
        r[chave].sort(key=lambda x: (x["nome"], x.get("data") or ""))
    r["ant_extras"].sort(key=lambda x: x["nome"])
    return {
        "competencia": f"{per['competencia']:%Y-%m}", "corte": corte, "por_dia": por_dia,
        "anterior": {"de": ai.isoformat(), "ate": af.isoformat()},
        "corrente": {"de": ci.isoformat(), "ate": cf.isoformat()},
        "vale_desde": vale.isoformat(), "pessoas": len(pessoas), "gerado_em": horario.texto(horario.agora()),
        "regras_hora_extra": hora_extra.para_json(cfg)["regras"], "he_minima": minima, "abater": abate,
        "descontar_esquecidas": desconta_esquecidas,
        "feriados_por_obra": {k: v for k, v in feriados_por_obra.items()}, "obra_empresa": obra_empresa,
        # os nacionais valem em toda obra — também na que ninguém dela estava naquele dia
        "feriados_nacionais": {l["data"].isoformat(): l["nome"] for l in db.todos(
            conn, "SELECT data, nome FROM ponto.feriados WHERE abrangencia = 'NACIONAL' AND data BETWEEN :i AND :f",
            i=ai, f=cf)},
        "empresas_nomes": nomes_empresas, "empresa": empresa,
        **r, "ps_faltas": linhas_faltas, "ps_extras": linhas_extras,
        "ps_extras_mes": [linha_ps_centesimal(i, e, m) for (i, e), m in
                          sorted(ps_extras_mes.items()) if m > 0],
        # as somas por pessoa, também na tela (01/12/2026, o dono: "somar todos os minutos de 70% de uma pessoa")
        "cor_extras_quebradas_total": quebradas_por_pessoa(r["cor_extras_quebradas"]),
        "ant_faltas_por_pessoa": faltas_por_pessoa(r["ant_faltas"]),
        "totais": {
            "ant_faltas_integrais": sum(1 for x in r["ant_faltas"] if x["tipo"] == "Falta integral"),
            "ant_faltas_parciais": sum(1 for x in r["ant_faltas"] if x["tipo"] != "Falta integral"),
            "ant_extras_minutos": sum(x["minutos"] for x in r["ant_extras"]),
            "cor_faltas_integrais": len(r["cor_faltas_integrais"]),
            "cor_faltas_parciais": len(r["cor_faltas_parciais"]),
            "cor_extras_horas": sum(x["horas"] for x in r["cor_extras_integrais"]),
            "cor_extras_quebradas_minutos": sum(x["minutos"] for x in r["cor_extras_quebradas"]),
            "ps_faltas": len(linhas_faltas), "ps_extras": len(linhas_extras),
            "ps_extras_mes": sum(1 for m in ps_extras_mes.values() if m > 0),
            "sem_id_fortes": len(r["sem_id_fortes"]),
            "conferencia": len(r["conferencia"]),
            "esquecidas": sum(1 for x in r["conferencia"] if x.get("tipo") == "BATIDA_ESQUECIDA"),
            "he_desconsideradas_dias": len(pequenas), "he_desconsideradas_minutos": sum(pequenas),
            "atrasos_desconsiderados_dias": len(pequenas_neg), "atrasos_desconsiderados_minutos": sum(pequenas_neg),
            "abatido_minutos": sum(x["minutos"] for x in r["abatimentos"]),
        },
    }


def _empresas_das_obras(conn: Connection, codigos: set) -> tuple[dict[str, Optional[int]], dict[str, str]]:
    """A empresa de cada obra do calendário ({código: empresa_id}) e o nome de cada empresa ({id: razão social}).
    Sem a coluna `obras.empresa_id` (ERP antigo), nada — o calendário fica como era, sem separar."""
    if not codigos or not relatorios._tem_coluna_publica(conn, "obras", "empresa_id"):
        return {}, {}
    linhas = db.todos(conn, "SELECT upper(codigo) AS codigo, empresa_id FROM public.obras WHERE upper(codigo) = ANY(:c)",
                      c=sorted(codigos))
    obra_empresa = {l["codigo"]: (int(l["empresa_id"]) if l["empresa_id"] is not None else None) for l in linhas}
    return obra_empresa, _nomes_de_empresas(conn, [i for i in obra_empresa.values() if i])


def _nomes_de_empresas(conn: Connection, ids: list) -> dict[str, str]:
    if not ids:
        return {}
    return {str(l["id"]): l["razao_social"] for l in db.todos(
        conn, "SELECT id, razao_social FROM public.empresas WHERE id = ANY(:i)", i=sorted(set(ids)))}


DIA_DA_SEMANA_INICIAL = ("S", "T", "Q", "Q", "S", "S", "D")      # segunda (0) a domingo (6), como o `weekday()`


def grupos_por_empresa(f: dict, obras: list[dict]) -> tuple[list[dict], list[dict]]:
    """PURA. As obras do calendário em duas partes: as da empresa escolhida (e as de empresa desconhecida, que não
    dá para separar) e as de OUTRAS empresas — onde o pessoal da empresa escolhida também trabalhou. Sem empresa
    escolhida, tudo fica na primeira parte."""
    empresa, de = f.get("empresa"), f.get("obra_empresa") or {}
    if not empresa:
        return obras, []
    minhas = [g for g in obras if de.get(g["obra"]) in (None, empresa)]
    outras = [g for g in obras if de.get(g["obra"]) not in (None, empresa)]
    return minhas, outras


# ---------------------------------------------------------------------------
# Os arquivos
# ---------------------------------------------------------------------------
PESSOA = [("Nome", "nome"), ("CPF", "cpf"), ("ID Fortes", "id_fortes"), ("Função", "funcao"), ("Obra", "obra")]


def _br(iso) -> str:
    return dt.date.fromisoformat(iso).strftime("%d/%m/%Y") if iso else ""


def _horas(m) -> float:
    return round((m or 0) / 60, 2)


# Cada parte: (título da aba, chave, colunas [(título, função da linha)]).
def _partes(f: dict) -> list[tuple[str, str, str, list]]:
    pessoa = [(t, (lambda k: lambda x: x.get(k) or "")(k)) for t, k in PESSOA]
    falta = [*pessoa, ("Data", lambda x: _br(x["data"])), ("Dia", lambda x: x.get("dia_semana") or ""),
             ("Tipo", lambda x: x["tipo"]), ("Horas que faltaram", lambda x: hhmm(x["minutos"])),
             ("Horas (decimal)", lambda x: _horas(x["minutos"])), ("Batidas do dia", lambda x: x.get("batidas") or ""),
             ("Atenção", lambda x: AVISO_ESQUECIDA if x.get("esquecida") else "")]
    ant, cor = f["anterior"], f["corrente"]
    pa = f"{_br(ant['de'])} a {_br(ant['ate'])}"
    pc = f"{_br(cor['de'])} a {_br(cor['ate'])}"
    return [
        ("ant_faltas", "Ant - Faltas", f"Mês anterior ({pa}) — faltas integrais e parciais", falta),
        ("ant_extras", "Ant - Horas extras", f"Mês anterior ({pa}) — total de horas extras por pessoa",
         [*pessoa, *[(f"HE {pct}%", (lambda k: lambda x: hhmm(x.get(k)))(f"he{pct}")) for pct in hora_extra.PERCENTUAIS],
          ("Total", lambda x: hhmm(x["minutos"])), ("Total (decimal)", lambda x: _horas(x["minutos"]))]),
        ("ant_extras_dias", "Ant - HE por dia", f"Mês anterior ({pa}) — horas extras dia a dia (para conferir)",
         [*pessoa, ("Data", lambda x: _br(x["data"])), ("Dia", lambda x: x.get("dia_semana") or ""),
          ("Evento", lambda x: x["rotulo"]), ("Horas", lambda x: hhmm(x["minutos"])), ("Feriado", lambda x: x["feriado"])]),
        ("cor_faltas_integrais", "Faltas integrais", f"Mês corrente ({pc}) — faltas integrais (vão no arquivo .ps)", falta),
        ("cor_faltas_parciais", "Faltas parciais", f"Mês corrente ({pc}) — faltas parciais, atrasos e saídas (lançar à mão)", falta),
        ("cor_extras_integrais", "HE integrais", f"Mês corrente ({pc}) — horas extras inteiras (vão no arquivo .ps)",
         [*pessoa, ("Evento", lambda x: x["rotulo"]), ("Código", lambda x: x["evento"]),
          ("Data no arquivo", lambda x: _br(x["data"])), ("Horas inteiras", lambda x: x["horas"]),
          ("Total do dia" if f.get("por_dia") else "Total do período", lambda x: hhmm(x["minutos_total"]))]),
        ("cor_extras_quebradas", "HE quebradas - por dia", f"Mês corrente ({pc}) — os minutos que sobram das horas extras, dia a dia (a soma por pessoa está na aba HE quebradas - total)",
         [*pessoa, ("Evento", lambda x: x["rotulo"]), ("Código", lambda x: x["evento"]),
          ("Data", lambda x: _br(x["data"])), ("Minutos", lambda x: x["minutos"]),
          ("Total do dia" if f.get("por_dia") else "Total do período", lambda x: hhmm(x["minutos_total"]))]),
        ("conferencia", "Conferência", "Para conferir antes de mandar", [*pessoa, ("Aviso", lambda x: x["aviso"])]),
    ]


PARTES = ("ant_faltas", "ant_extras", "ant_extras_dias", "cor_faltas_integrais", "cor_faltas_parciais",
          "cor_extras_integrais", "cor_extras_quebradas", "conferencia")


# AS HORAS QUEBRADAS SOMADAS POR PESSOA (01/12/2026, o dono: "no relatório de horas quebradas (…) a aba principal (…)
# que some os minutos por pessoa. Por exemplo, se uma pessoa tem 2 minutos e 5 minutos no dia e 3 no outro, eu quero
# que some"). Com a hora extra indo ao .ps dia a dia, cada dia deixa a sua sobra de minutos; a contabilidade lança a
# soma. Uma linha por pessoa e percentual (50% e 100% são eventos diferentes no Fortes).
def quebradas_por_pessoa(linhas: list[dict]) -> list[dict]:
    """PURA. As linhas de horas quebradas (uma por pessoa, evento e dia) somadas por pessoa e evento."""
    soma: dict = {}
    for x in linhas:
        k = (x.get("nome") or "", x.get("cpf") or "", x["evento"])
        g = soma.setdefault(k, {**{c: x.get(c) for c in ("nome", "cpf", "id_fortes", "funcao", "obra", "colaborador_id", "vinculo")},
                                "evento": x["evento"], "rotulo": x["rotulo"], "minutos": 0, "dias": []})
        g["minutos"] += x["minutos"]
        g["dias"].append(f"{_br(x['data'])[:5]} ({x['minutos']} min)")
    return [soma[k] for k in sorted(soma)]


# AS FALTAS DO MÊS ANTERIOR CONTADAS POR PESSOA (01/12/2026, o dono: "preciso que o relatório de faltas do mês
# anterior tenha uma aba com a qtd de faltas por pessoa"). Primeira aba do relatório "Mês anterior · faltas": quantas
# faltas integrais e quantas parciais (atrasos e saídas entram nas parciais, como na lista), e as horas de cada.
def faltas_por_pessoa(linhas: list[dict]) -> list[dict]:
    """PURA. As linhas de faltas (uma por pessoa e dia) contadas por pessoa."""
    soma: dict = {}
    for x in linhas:
        k = (x.get("nome") or "", x.get("cpf") or "")
        g = soma.setdefault(k, {**{c: x.get(c) for c in ("nome", "cpf", "id_fortes", "funcao", "obra", "colaborador_id", "vinculo")},
                                "integrais": 0, "parciais": 0, "min_integrais": 0, "min_parciais": 0, "dias": []})
        if x.get("tipo") == "Falta integral":
            g["integrais"] += 1
            g["min_integrais"] += int(x.get("minutos") or 0)
        else:
            g["parciais"] += 1
            g["min_parciais"] += int(x.get("minutos") or 0)
        g["dias"].append(_br(x["data"])[:5] + ("" if x.get("tipo") == "Falta integral" else " (parcial)"))
    return [soma[k] for k in sorted(soma)]


def _aba_faltas_por_pessoa(wb, f: dict, primeira: bool, negrito, cab):
    from openpyxl.styles import Font
    ws = wb.active if primeira else wb.create_sheet()
    ws.title = "Ant - Faltas por pessoa"
    ant = f["anterior"]
    ws.append([f"Mês anterior ({_br(ant['de'])} a {_br(ant['ate'])}) — quantidade de faltas por pessoa"])
    ws["A1"].font = Font(bold=True, size=12)
    ws.append(["Nome", "CPF", "ID Fortes", "Função", "Obra", "Faltas integrais", "Faltas parciais", "Total de faltas",
               "Horas (integrais)", "Horas (parciais)", "Horas (total)", "Horas (decimal)", "Dias"])
    for cel in ws[2]:
        cel.font, cel.fill = negrito, cab
    linhas = faltas_por_pessoa(f.get("ant_faltas") or [])
    for g in linhas:
        total = g["min_integrais"] + g["min_parciais"]
        ws.append([g["nome"] or "", g["cpf"] or "", g["id_fortes"] or "", g["funcao"] or "", g["obra"] or "",
                   g["integrais"], g["parciais"], g["integrais"] + g["parciais"], hhmm(g["min_integrais"]),
                   hhmm(g["min_parciais"]), hhmm(total), _horas(total), ", ".join(g["dias"])])
    if linhas:
        ti, tp = sum(g["integrais"] for g in linhas), sum(g["parciais"] for g in linhas)
        mi, mp = sum(g["min_integrais"] for g in linhas), sum(g["min_parciais"] for g in linhas)
        ws.append(["Total", "", "", "", "", ti, tp, ti + tp, hhmm(mi), hhmm(mp), hhmm(mi + mp), _horas(mi + mp), ""])
        for cel in ws[ws.max_row]:
            cel.font = negrito
    else:
        ws.append(["(nenhuma falta neste período)"])
    for i, w in enumerate((32, 16, 10, 22, 10, 10, 10, 10, 11, 11, 11, 10, 60)):
        ws.column_dimensions[chr(65 + i)].width = w
    ws.freeze_panes = "A3"


def _aba_quebradas_por_pessoa(wb, f: dict, primeira: bool, negrito, cab):
    from openpyxl.styles import Font
    ws = wb.active if primeira else wb.create_sheet()
    ws.title = "HE quebradas - total"
    cor = f["corrente"]
    ws.append([f"Mês corrente ({_br(cor['de'])} a {_br(cor['ate'])}) — horas extras quebradas SOMADAS por pessoa "
               "(os minutos que sobram de cada dia; as horas inteiras vão no .ps)"])
    ws["A1"].font = Font(bold=True, size=12)
    cols = ["Nome", "CPF", "ID Fortes", "Função", "Obra", "Evento", "Código", "Minutos somados", "Em horas",
            "Horas (decimal)", "Dias que somam"]
    ws.append(cols)
    for cel in ws[2]:
        cel.font, cel.fill = negrito, cab
    linhas = quebradas_por_pessoa(f.get("cor_extras_quebradas") or [])
    for g in linhas:
        ws.append([g["nome"] or "", g["cpf"] or "", g["id_fortes"] or "", g["funcao"] or "", g["obra"] or "",
                   g["rotulo"], g["evento"], g["minutos"], hhmm(g["minutos"]), _horas(g["minutos"]), ", ".join(g["dias"])])
    if linhas:
        total = sum(g["minutos"] for g in linhas)
        ws.append(["Total", "", "", "", "", "", "", total, hhmm(total), _horas(total), ""])
        for cel in ws[ws.max_row]:
            cel.font = negrito
    else:
        ws.append(["(nada neste período)"])
    for i, w in enumerate((32, 16, 10, 22, 10, 18, 8, 10, 10, 10, 60)):
        ws.column_dimensions[chr(65 + i)].width = w
    ws.freeze_panes = "A3"


def excel(f: dict, so: Optional[str] = None) -> bytes:
    """O relatório geral (todas as abas, com o resumo na frente) ou uma parte só (`so`)."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill
    wb = Workbook()
    negrito, cab = Font(bold=True), PatternFill("solid", fgColor="E8EEF6")
    partes = [x for x in _partes(f) if not so or x[0] == so]
    if not partes:
        raise ErroDeValidacao("parte do fechamento desconhecida", campo="parte")
    primeira = True
    if not so:
        ws = wb.active
        ws.title = "Resumo"
        primeira = False
        t = f["totais"]
        ant, cor = f["anterior"], f["corrente"]
        linhas = [
            (f"Fechamento da folha de {f['competencia'][5:]}/{f['competencia'][:4]}", ""),
            ("Gerado em", f["gerado_em"]),
            ("", ""),
            (f"MÊS ANTERIOR ({_br(ant['de'])} a {_br(ant['ate'])}) — em planilha", ""),
            ("Faltas integrais", t["ant_faltas_integrais"]), ("Faltas parciais, atrasos e saídas", t["ant_faltas_parciais"]),
            ("Horas extras (total)", hhmm(t["ant_extras_minutos"])),
            ("", ""),
            (f"MÊS CORRENTE ({_br(cor['de'])} a {_br(cor['ate'])})", ""),
            ("Faltas integrais (arquivo .ps de faltas)", t["cor_faltas_integrais"]),
            ("Linhas no .ps de faltas", t["ps_faltas"]),
            ("Faltas parciais, atrasos e saídas (planilha)", t["cor_faltas_parciais"]),
            ("Horas extras inteiras (arquivo .ps de horas extras)", t["cor_extras_horas"]),
            ("Linhas no .ps de horas extras", t["ps_extras"]),
            ("Horas extras quebradas (planilha)", hhmm(t["cor_extras_quebradas_minutos"])),
            (f"Hora extra do dia de até {f.get('he_minima') or 0} min, desconsiderada",
             f"{t.get('he_desconsideradas_dias', 0)} dia(s), {hhmm(t.get('he_desconsideradas_minutos', 0))}"
             if f.get("he_minima") else "nenhuma (tudo entra)"),
            ("", ""),
            ("Para conferir (aba Conferência)", t["conferencia"]),
            ("", ""),
            *[("Percentual da hora extra" if i == 0 else "",
               f"{x['rotulo']}: semana {x['semana']}% · sábado {x['sabado']}% · domingo {x['domingo']}% · feriado {x['feriado']}%")
              for i, x in enumerate(f.get("regras_hora_extra") or [])],
            ("", "a hora extra do mês corrente vai no .ps " + ("dia a dia" if f.get("por_dia") else
                                                                 "como o total do período, com a data do dia " + _br(cor["ate"]))),
            ("", "quem tem banco de horas: horas extras e faltas parciais vão para o banco"),
            ("Atrasos abatidos das horas extras", hhmm(t.get("abatido_minutos", 0)) if f.get("abater")
             else "não (o abatimento está desligado: os atrasos vão para desconto)"),
            (f"Atrasos de até {f.get('he_minima') or 0} min, desconsiderados",
             f"{t.get('atrasos_desconsiderados_dias', 0)} dia(s), {hhmm(t.get('atrasos_desconsiderados_minutos', 0))}"
             if f.get("he_minima") else "nenhum"),
        ]
        for a, b in linhas:
            ws.append([a, b])
        ws["A1"].font = Font(bold=True, size=13)
        for c in ("A4", "A9"):
            ws[c].font = negrito
        ws.column_dimensions["A"].width = 52
        ws.column_dimensions["B"].width = 60
    for chave, aba, titulo, colunas in partes:
        if chave == "cor_extras_quebradas":
            _aba_quebradas_por_pessoa(wb, f, primeira, negrito, cab)
            primeira = False
        if chave == "ant_faltas":
            _aba_faltas_por_pessoa(wb, f, primeira, negrito, cab)
            primeira = False
        ws = wb.active if primeira else wb.create_sheet()
        primeira = False
        ws.title = aba[:31]
        ws.append([titulo])
        ws["A1"].font = Font(bold=True, size=12)
        ws.append([c[0] for c in colunas])
        for cel in ws[2]:
            cel.font, cel.fill = negrito, cab
        for x in f[chave]:
            ws.append([fn(x) for _, fn in colunas])
        if not f[chave]:
            ws.append(["(nada neste período)"])
        for i, (nome, _) in enumerate(colunas):
            ws.column_dimensions[chr(65 + i) if i < 26 else "A"].width = max(12, min(45, len(nome) + 6))
        ws.freeze_panes = "A3"
    saida = io.BytesIO()
    wb.save(saida)
    return saida.getvalue()


# ---------------------------------------------------------------------------
# AS HORAS EXTRAS PARA A SUPERVISÃO CONFERIR (29/10/2026). O dono: *"a gente sempre encaminha o relatório para
# os encarregados e supervisores de obra (…) para saber se tem coerência aquela quantidade de horas extras de
# cada funcionário (…) visualmente é uma espécie de calendário, cada coluna do dia (…) agrupado por obra (…) em
# cada dia a quantidade de horas extras e um totalizador ao final (…) em paisagem, para caber tudo."*
# O período é o da folha inteira (26 a 25); a obra é a do dia (onde a pessoa bateu), então quem trabalhou em
# duas obras aparece nas duas, cada uma com os seus dias.
# ---------------------------------------------------------------------------
def supervisao(f: dict) -> dict:
    """PURA. {dias: [iso], obras: [{obra, nome, pessoas: [{…, dias: {iso: min}, total}], por_dia, total}]}."""
    de, ate = dt.date.fromisoformat(f["anterior"]["de"]), dt.date.fromisoformat(f["corrente"]["ate"])
    dias = [(de + dt.timedelta(days=i)).isoformat() for i in range((ate - de).days + 1)]
    grupos: dict = {}

    def pessoa_do_grupo(x):
        g = grupos.setdefault(x["obra_do_dia"] or "", {"obra": x["obra_do_dia"] or "", "nome": x.get("obra_nome") or "",
                                                       "pessoas": {}, "por_dia": defaultdict(int), "total": 0,
                                                       "atrasos": 0})
        return g, g["pessoas"].setdefault(x["colaborador_id"], {
            "nome": x["nome"], "funcao": x.get("funcao") or "", "cpf": x.get("cpf"), "banco": x.get("banco"),
            "vinculo": rotulo_do_vinculo(x.get("vinculo")),
            "dias": defaultdict(int), "negadas": {}, "pequenas": {}, "negativos": {}, "trabalhou": {}, "total": 0,
            "atrasos": 0, "ajustados": set()})

    # as horas a menos (30/10/2026): em vermelho no calendário; o atraso (dia completo com horas a menos) soma em
    # "atrasos" e, com o abatimento ligado, sai do saldo; falta parcial e falta inteira só aparecem
    for x in (f.get("neg_dias") or []) + (f.get("he_dias") or []):
        if x.get("ajustado"):
            pessoa_do_grupo(x)[1]["ajustados"].add(x["data"])
    for x in f.get("neg_dias") or []:
        g, p = pessoa_do_grupo(x)
        p["negativos"][x["data"]] = {"minutos": x["minutos"], "tipo": x["tipo"], "desconsiderada": x.get("desconsiderada")}
        if x["tipo"] == "ATRASO" and not x.get("desconsiderada"):
            p["atrasos"] += x["minutos"]
            g["atrasos"] += x["minutos"]
    for x in f.get("he_dias") or []:
        g, p = pessoa_do_grupo(x)
        if x.get("negada"):                 # negada na conferência: aparece, mas fora da soma
            p["negadas"][x["data"]] = x["minutos"]
            continue
        if x.get("desconsiderada"):         # pequena demais (até a tolerância escolhida): idem
            p["pequenas"][x["data"]] = x["minutos"]
            continue
        p["dias"][x["data"]] += x["minutos"]
        p["total"] += x["minutos"]
        g["por_dia"][x["data"]] += x["minutos"]
        g["total"] += x["minutos"]
    # o dia trabalhado sem hora a mais nem a menos (30/10/2026): ✓, só de quem já está no calendário
    no_calendario = {x["colaborador_id"] for x in (f.get("he_dias") or []) + (f.get("neg_dias") or [])}
    for x in f.get("trab_dias") or []:
        if f.get("calendario_todos") or x["colaborador_id"] in no_calendario:
            p = pessoa_do_grupo(x)[1]
            p["trabalhou"][x["data"]] = x["minutos"]
            if x.get("ajustado"):
                p["ajustados"].add(x["data"])
    obras = []
    nacionais = f.get("feriados_nacionais") or {}
    for g in sorted(grupos.values(), key=lambda g: (not g["obra"], g["obra"])):
        emp = (f.get("obra_empresa") or {}).get(g["obra"])
        obras.append({**g, "pessoas": sorted(({**p, "dias": dict(p["dias"])} for p in g["pessoas"].values()),
                                              key=lambda p: p["nome"]),
                      "por_dia": dict(g["por_dia"]),
                      "feriados": {**nacionais, **((f.get("feriados_por_obra") or {}).get(g["obra"]) or {})},
                      "empresa_nome": (f.get("empresas_nomes") or {}).get(str(emp)) if emp else ""})
    for g in obras:
        for p in g["pessoas"]:
            p["saldo"] = p["total"] - (p["atrasos"] if f.get("abater") and not p.get("banco") else 0)
    minhas, outras = grupos_por_empresa(f, obras)
    for g in outras:
        g["outra_empresa"] = True
    return {"dias": dias, "obras": minhas + outras, "total": sum(g["total"] for g in obras),
            "empresa_nome": (f.get("empresas_nomes") or {}).get(str(f.get("empresa"))) if f.get("empresa") else ""}


def rotulo_do_vinculo(v) -> str:
    """PURA. A etiqueta do calendário (25/11/2026, o dono: "CLT ou prestador")."""
    return {"CTPS": "CLT", "Prestador": "Prestador"}.get(v or "", "")





def excel_supervisao(f: dict) -> bytes:
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Font, PatternFill
    from openpyxl.utils import get_column_letter
    s = supervisao(f)
    wb = Workbook()
    ws = wb.active
    ws.title = "Horas extras por obra"
    ws.page_setup.orientation = "landscape"
    ws.page_setup.fitToWidth, ws.page_setup.fitToHeight = 1, 0
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    negrito, cab, obra_fill = Font(bold=True), PatternFill("solid", fgColor="E8EEF6"), PatternFill("solid", fgColor="D9E2F0")
    azul, vermelho, cinza = Font(color="1D4ED8"), Font(color="B91C1C"), Font(color="9CA3AF")
    trabalhou = Font(color="6B7280")
    fds_fill, feriado_fill = PatternFill("solid", fgColor="F3F4F6"), PatternFill("solid", fgColor="FDE7C2")
    comp = f["competencia"]
    ws.append([f"Horas extras para conferência da supervisão — folha de {comp[5:]}/{comp[:4]} "
               f"({_br(s['dias'][0])} a {_br(s['dias'][-1])})"])
    ws["A1"].font = Font(bold=True, size=13)
    ws.append([f"Gerado em {f['gerado_em']}. Em cada dia, as horas extras daquele dia (h:mm), na obra em que a pessoa "
               "bateu o ponto. (banco) = a pessoa tem banco de horas: a hora extra vai para o banco, não para a folha. "
               + (f"Entre parênteses = até {f['he_minima']} min, desconsiderada. " if f.get("he_minima") else "")
               + "\"negada\" = negada na conferência. As duas ficam fora do total. Em vermelho, as horas a menos "
               "(atraso ou saída antecipada; \"falta\" = o dia inteiro). ✓ = trabalhou no horário, sem hora a mais "
               "nem a menos. "
               + ("O saldo é a hora extra menos os atrasos (o abatimento está ligado)." if f.get("abater")
                  else "Os atrasos não são abatidos das horas extras (o abatimento está desligado).")
               + " Em cinza, sábado e domingo; em laranja, o feriado. * = dia com batida incluída por ajuste."])
    datas = [dt.date.fromisoformat(d) for d in s["dias"]]
    dias_cab = [f"{d:%d/%m}\n{DIA_DA_SEMANA_INICIAL[d.weekday()]}" for d in datas]
    separou = False
    for g in s["obras"]:
        if g.get("outra_empresa") and not separou:
            separou = True
            ws.append([])
            ws.append([f"Funcionários da {s['empresa_nome'] or 'empresa escolhida'} que também trabalharam em obras "
                       "de outras empresas"])
            ws.cell(row=ws.max_row, column=1).font = Font(bold=True, size=13)
        ws.append([])
        ws.append([f"Obra {g['obra'] or 'sem obra'}" + (f" — {g['nome']}" if g["nome"] else "")
                   + (f" ({g['empresa_nome']})" if g.get("outra_empresa") and g.get("empresa_nome") else "")])
        linha = ws.max_row
        for cel in ws[linha]:
            cel.font, cel.fill = Font(bold=True, size=12), obra_fill
        ws.append(["Funcionário", "Função", *dias_cab, "Extras", "Atrasos", "Saldo"])
        for i, cel in enumerate(ws[ws.max_row]):
            cel.font, cel.fill = negrito, cab
            cel.alignment = Alignment(horizontal="center", wrap_text=True)
            if 2 <= i < 2 + len(datas):
                d = s["dias"][i - 2]
                if g["feriados"].get(d):
                    cel.fill = feriado_fill
                elif datas[i - 2].weekday() >= 5:
                    cel.fill = fds_fill
        for p in g["pessoas"]:
            celulas, fontes = [], []
            for d in s["dias"]:
                ng = p["negativos"].get(d)
                if p["dias"].get(d):
                    celulas.append(hhmm(p["dias"][d])); fontes.append(azul)
                elif p["negadas"].get(d):
                    celulas.append(f"negada {hhmm(p['negadas'][d])}"); fontes.append(cinza)
                elif p["pequenas"].get(d):
                    celulas.append(f"({hhmm(p['pequenas'][d])})"); fontes.append(cinza)
                elif ng:
                    celulas.append("falta" if ng["tipo"] == "INTEGRAL" else
                                   (f"(-{hhmm(ng['minutos'])})" if ng.get("desconsiderada") else f"-{hhmm(ng['minutos'])}"))
                    fontes.append(cinza if ng.get("desconsiderada") else vermelho)
                elif p["trabalhou"].get(d):
                    celulas.append("✓"); fontes.append(trabalhou)
                else:
                    celulas.append(""); fontes.append(None)
                if celulas[-1] and d in p.get("ajustados", ()):
                    celulas[-1] += "*"
            ws.append([p["nome"] + (" (banco)" if p.get("banco") else ""),
                       " - ".join(x for x in (p["funcao"], p.get("vinculo")) if x), *celulas,
                       hhmm(p["total"]), f"-{hhmm(p['atrasos'])}" if p["atrasos"] else "",
                       (("-" if p["saldo"] < 0 else "") + hhmm(abs(p["saldo"]))) if f.get("abater") else ""])
            linha = ws.max_row
            for i, fonte in enumerate(fontes):
                if fonte is not None:
                    ws.cell(row=linha, column=3 + i).font = fonte
                d = s["dias"][i]
                if g["feriados"].get(d):
                    ws.cell(row=linha, column=3 + i).fill = feriado_fill
                elif datas[i].weekday() >= 5:
                    ws.cell(row=linha, column=3 + i).fill = fds_fill
        ws.append(["Total da obra", "", *[hhmm(g["por_dia"][d]) if g["por_dia"].get(d) else "" for d in s["dias"]],
                   hhmm(g["total"]), f"-{hhmm(g['atrasos'])}" if g["atrasos"] else "",
                   hhmm(sum(p["saldo"] for p in g["pessoas"])) if f.get("abater") else ""])
        for cel in ws[ws.max_row]:
            cel.font = negrito
    if not s["obras"]:
        ws.append(["Nenhuma hora extra neste período."])
    ws.column_dimensions["A"].width = 34
    ws.column_dimensions["B"].width = 18
    for i in range(len(s["dias"]) + 1):
        ws.column_dimensions[get_column_letter(3 + i)].width = 6.5
    ws.column_dimensions[get_column_letter(3 + len(s["dias"]))].width = 8
    saida = io.BytesIO()
    wb.save(saida)
    return saida.getvalue()


# ===========================================================================
# ⚑ O RELATÓRIO DA DRE (30/12/2026). O dono: *"esses relatórios tá meio bagunçado (…) um monte de botão de um monte
# de tipo de relatório diferente (…) a gente pode gerar um novo relatório mais completo"*. Um zip com o que a
# contabilidade precisa, e nada mais:
#   · o Excel com TRÊS abas —
#       1. Faltas — do mês anterior, inteiras e meias; do corrente, SÓ as meias (as inteiras vão no .ps). Por
#          pessoa, com as datas. Sem atraso e sem saída antecipada;
#       2. Ausências justificadas — da competência inteira: SÓ atestado, licença e declaração de comparecimento
#          ("para efeito de social, descontos, férias (…) o resto não importa" — dispensa, troca de plantão, folga
#          do banco ficam de fora);
#       3. Horas extras do mês anterior — uma linha por pessoa e percentual, o total, e na observação cada dia;
#   · o .ps das faltas inteiras do mês corrente (o de sempre);
#   · o .ps das horas extras do mês corrente em hora centesimal (inteiras e quebradas juntas, eventos 060/061/
#     062/064) — o que substitui o .ps de horas inteiras + a planilha das quebradas.
# Só quem tem carteira (CTPS), como os .ps: é para a folha.
# ===========================================================================
TIPOS_DA_DRE = ("ATESTADO", "LICENCA")      # a declaração de comparecimento é um ATESTADO com subtipo


def ausencias_da_dre(conn: Connection, quem: Quem, f: dict, filtros: Optional[dict] = None) -> dict:
    """As ausências justificadas que a DRE usa — atestado (com a declaração de comparecimento) e licença —, separadas
    em {"anterior": [...], "corrente": [...]}: a que atravessa os dois aparece nos dois, com os dias de cada um."""
    saida = {}
    de_tudo = dt.date.fromisoformat(f["anterior"]["de"])
    ate_tudo = dt.date.fromisoformat(f["corrente"]["ate"])
    pessoas = [p for p in relatorios.recorte(conn, quem, "fechamento", de_tudo, ate_tudo, filtros or {})
               if relatorios.conta_horas(p)]
    for parte in ("anterior", "corrente"):
        de, ate = dt.date.fromisoformat(f[parte]["de"]), dt.date.fromisoformat(f[parte]["ate"])
        saida[parte] = relatorios.justificadas(conn, quem, pessoas, de, ate, tipos=list(TIPOS_DA_DRE))["linhas"]
    return saida


# ⚑ 30/12/2026 — MEIA FALTA É MEIO PERÍODO QUE NÃO FOI TRABALHADO. O dono, diante de "Meia falta (dia todo) 0:01":
# *"está errado, não era para aparecer nesse relatório"*. O dia "parcial" do espelho também é o de batida faltando
# em cada par (o almoço sem bater) com a pessoa tendo trabalhado o dia: isso não é meia falta. Fica só o período
# inteiro sem prova (manhã, tarde ou noite) e com mais horas a menos que a tolerância da tela.
PERIODOS_DE_MEIA_FALTA = ("Falta parcial (manhã)", "Falta parcial (tarde)", "Falta parcial (noite)")


def e_meia_falta(x: dict, tolerancia: int = 0) -> bool:
    """PURA. A falta parcial que a DRE lança como meia falta."""
    return x.get("tipo") in PERIODOS_DE_MEIA_FALTA and int(x.get("minutos") or 0) > int(tolerancia or 0)


def faltas_da_dre(f: dict) -> dict:
    """PURA. {"anterior": inteiras e meias do mês anterior, "corrente": só as meias do corrente} — as inteiras do
    corrente vão no .ps. Sem atraso/saída e sem o desconto do banco."""
    tol = f.get("he_minima") or 0

    def fica(x):
        return x.get("vinculo", "CTPS") == "CTPS" and (x["tipo"] == "Falta integral" or e_meia_falta(x, tol))
    ordem = lambda x: (x["nome"], x.get("data") or "")      # noqa: E731
    return {"anterior": sorted((x for x in f.get("ant_faltas") or [] if fica(x)), key=ordem),
            "corrente": sorted((x for x in f.get("cor_faltas_parciais") or [] if fica(x)), key=ordem)}


def extras_anteriores_da_dre(f: dict) -> list[dict]:
    """PURA. Uma linha por pessoa e percentual: o total do mês anterior e cada dia na observação."""
    dias: dict = defaultdict(list)
    for x in f.get("ant_extras_dias") or []:
        dias[(x["colaborador_id"], x["evento"])].append(x)
    abatido = defaultdict(int)
    for x in f.get("abatimentos") or []:
        if x.get("periodo") == "anterior":
            abatido[x["colaborador_id"]] += int(x.get("minutos") or 0)
    saida = []
    for p in f.get("ant_extras") or []:
        if p.get("vinculo", "CTPS") != "CTPS":
            continue
        primeira = True
        for pct, cod in hora_extra.EVENTO_DO_PERCENTUAL.items():
            m = int(p.get(f"he{pct}") or 0)
            if m <= 0:
                continue
            obs = "; ".join(f"{_br(d['data'])[:5]}: {hhmm(d['minutos'])}"
                            for d in sorted(dias[(p["colaborador_id"], cod)], key=lambda d: d["data"]))
            if primeira and abatido[p["colaborador_id"]]:
                obs += f" (já abatidos {hhmm(abatido[p['colaborador_id']])} de atrasos)"
            primeira = False
            saida.append({**p, "percentual": pct, "evento": EVENTO_CENTESIMAL.get(cod, cod), "minutos": m,
                          "observacao": obs})
    return sorted(saida, key=lambda x: (x["nome"], x["percentual"]))


def excel_dre(f: dict, ausencias) -> bytes:
    """Cinco abas (30/12/2026, o dono: "separar (…) faltas mês anterior, meias faltas mês corrente (…) ausências mês
    anterior, ausências mês corrente (…) não precisa deixar linha livre")."""
    from openpyxl import Workbook
    from openpyxl.styles import Font
    from openpyxl.utils import get_column_letter
    negrito = Font(bold=True)
    wb = Workbook()
    ant, cor = f["anterior"], f["corrente"]
    pa = f"{_br(ant['de'])} a {_br(ant['ate'])}"
    pc = f"{_br(cor['de'])} a {_br(cor['ate'])}"
    if isinstance(ausencias, list):            # o formato antigo: tudo junto
        ausencias = {"anterior": ausencias, "corrente": []}
    pessoa = ["Nome", "CPF", "ID Fortes", "Função", "Obra"]

    def p(x):
        return [x.get("nome") or "", x.get("cpf") or "", x.get("id_fortes") or "", x.get("funcao") or "",
                x.get("obra") or ""]

    def aba(nome, titulo, cabecalho, linhas, larguras):
        ws = wb.active if wb.active.title == "Sheet" else wb.create_sheet()
        ws.title = nome
        ws.append([titulo]); ws["A1"].font = Font(bold=True, size=12)
        ws.append(cabecalho)
        for c in ws[2]:
            c.font = negrito
        for valores in linhas:
            ws.append(valores)
        if not linhas:
            ws.append(["Nada neste período."])
        for i, w in enumerate(larguras):
            ws.column_dimensions[get_column_letter(i + 1)].width = w
        ws.freeze_panes = "A3"

    def falta(x):
        return [*p(x), _br(x["data"]), x.get("dia_semana") or "",
                "Falta inteira" if x["tipo"] == "Falta integral" else x["tipo"].replace("Falta parcial", "Meia falta"),
                hhmm(x["minutos"])]

    def ausencia(x):
        return [*p(x), x["rotulo"], _br(x["de"]), _br(x["ate"]), x["dias"] or "",
                hhmm(x["horas"]) if x.get("horas") else "", "" if x.get("sigiloso") else (x.get("cid") or ""),
                "anexado" if x.get("tem_documento") else "sem documento"]
    fal = faltas_da_dre(f)
    cab_falta = [*pessoa, "Data", "Dia", "Tipo", "Horas"]
    larg_falta = [32, 15, 10, 22, 14, 12, 10, 22, 8]
    cab_aus = [*pessoa, "Tipo", "De", "Até", "Dias abonados", "Horas abonadas", "CID", "Documento"]
    larg_aus = [32, 15, 10, 22, 14, 44, 12, 12, 8, 9, 8, 14]
    ordem_aus = lambda x: (x["nome"], x["de"])      # noqa: E731
    aba("Faltas mês anterior", f"Faltas do mês anterior ({pa}) — inteiras e meias faltas; sem atrasos e saídas",
        cab_falta, [falta(x) for x in fal["anterior"]], larg_falta)
    aba("Meias faltas mês corrente", f"Meias faltas do mês corrente ({pc}) — as faltas inteiras vão no arquivo .ps",
        cab_falta, [falta(x) for x in fal["corrente"]], larg_falta)
    aba("Ausências mês anterior", f"Ausências justificadas do mês anterior ({pa}) — atestados, licenças e declarações",
        cab_aus, [ausencia(x) for x in sorted(ausencias.get("anterior") or [], key=ordem_aus)], larg_aus)
    aba("Ausências mês corrente", f"Ausências justificadas do mês corrente ({pc}) — atestados, licenças e declarações",
        cab_aus, [ausencia(x) for x in sorted(ausencias.get("corrente") or [], key=ordem_aus)], larg_aus)
    aba("HE mês anterior", f"Horas extras do mês anterior ({pa}) — o total por pessoa e percentual",
        [*pessoa, "Percentual", "Evento", "Total", "Observação (dia a dia)"],
        [[*p(x), f"{x['percentual']}%", x["evento"], hhmm(x["minutos"]), x["observacao"]]
         for x in extras_anteriores_da_dre(f)], [32, 15, 10, 22, 14, 10, 8, 8, 70])
    saida = io.BytesIO()
    wb.save(saida)
    return saida.getvalue()


def zip_dre(f: dict, ausencias) -> bytes:
    import zipfile
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr(nome_do_arquivo(f, "dre_xlsx"), excel_dre(f, ausencias))
        z.writestr(nome_do_arquivo(f, "ps_faltas"), arquivo_ps(f["ps_faltas"]))
        z.writestr(nome_do_arquivo(f, "ps_extras_mes"), arquivo_ps_mes(f.get("ps_extras_mes") or []))
    return buf.getvalue()


# ---------------------------------------------------------------------------
# ⚑ O CÓDIGO DO FORTES GRAVADO DA TELA DO FECHAMENTO (30/12/2026). O dono: *"na hora que a gente tentar gerar e
# alguém não tiver, aí já abre uma telinha modal para a gente inserir (…) gravar e atualizar o cadastro da pessoa na
# tela"*. Grava no cadastro do ERP (`colaboradores.id_fortes`, a fonte — é dele que a cópia da Análise de SPs é
# enchida) E na cópia (`analisesps.colaborador`, que o ponto lê), para o arquivo seguinte já sair com o código.
# UM CÓDIGO, UMA PESSOA: o código que já é de outra pessoa é recusado, com o nome dela — o salário de uma iria
# para a outra.
# ---------------------------------------------------------------------------
def gravar_ids_fortes(conn: Connection, quem: Quem, itens: list[dict]) -> list[dict]:
    """`itens`: [{colaborador_id, codigo}]. Cada um no seu ponto de salvamento: um recusado não desfaz os outros."""
    from . import ocorrencias
    saida = []
    tem_erp = db.tem_coluna_em(conn, "public", "colaboradores", "id_fortes")
    tem_copia = db.tem_coluna_em(conn, "analisesps", "colaborador", "id_fortes")
    for it in itens or []:
        r = {"colaborador_id": it.get("colaborador_id")}
        try:
            with conn.begin_nested():
                r.update(_gravar_um_id(conn, quem, it, tem_erp, tem_copia))
        except (ErroDeValidacao, ocorrencias.NaoEncontrado) as e:
            r.update(ok=False, erro=str(e))
        except (KeyError, TypeError, ValueError):
            r.update(ok=False, erro="linha ilegível")
        saida.append(r)
    return saida


def _gravar_um_id(conn: Connection, quem: Quem, it: dict, tem_erp: bool, tem_copia: bool) -> dict:
    from . import ocorrencias
    cid = int(it["colaborador_id"])
    pessoa = ocorrencias.exigir_pessoa_no_alcance(conn, quem, cid)
    codigo, erro = id_fortes_ok(it.get("codigo"))
    if erro:
        raise ErroDeValidacao(f"{pessoa['nome']}: código inválido "
                              f"({'vazio' if erro == 'ID Fortes ausente' else erro})")
    cpf = _so_digitos(pessoa.get("cpf"))
    outro = None
    if tem_erp:
        outro = db.um(conn, """SELECT nome FROM public.colaboradores
                                WHERE id <> :i AND ltrim(coalesce(id_fortes, ''), '0') = ltrim(:c, '0')
                                LIMIT 1""", i=cid, c=codigo)
    if not outro and tem_copia:
        outro = db.um(conn, """SELECT nome FROM analisesps.colaborador
                                WHERE cpf <> :p AND ltrim(coalesce(id_fortes, ''), '0') = ltrim(:c, '0')
                                LIMIT 1""", p=cpf, c=codigo)
    if outro:
        raise ErroDeValidacao(f"{pessoa['nome']}: o código {codigo} já é de {outro['nome']} — confira no Fortes")
    if tem_erp:
        conn.execute(_texto("UPDATE public.colaboradores SET id_fortes = :c WHERE id = :i"), {"c": codigo, "i": cid})
    if tem_copia and cpf:
        conn.execute(_texto("UPDATE analisesps.colaborador SET id_fortes = :c WHERE cpf = :p"), {"c": codigo, "p": cpf})
    logger.info("Ponto: código do Fortes de %s gravado por %s no fechamento: %s", pessoa["nome"], quem.nome, codigo)
    return {"ok": True, "nome": pessoa["nome"], "codigo": codigo}


def _texto(sql: str):
    from sqlalchemy import text
    return text(sql)


def nome_do_arquivo(f: dict, qual: str) -> str:
    comp = f["competencia"].replace("-", "")
    return {"geral": f"fechamento_folha_{comp}.xlsx", "ps_faltas": f"faltas_{comp}.ps",
            "ps_extras": f"horas_extras_{comp}.ps", "zip": f"fechamento_folha_{comp}.zip",
            "ps_extras_mes": f"horas_extras_do_mes_centesimal_{comp}.ps",
            "dre": f"relatorio_dre_{comp}.zip", "dre_xlsx": f"relatorio_dre_{comp}.xlsx",
            "supervisao": f"horas_extras_para_supervisao_{comp}.xlsx"}.get(
        qual, f"fechamento_{comp}_{qual}.xlsx")


def arquivo(f: dict, qual: str) -> tuple[bytes, str, str]:
    """(conteúdo, nome, tipo) — o geral, um dos .ps, uma parte em Excel, ou os três num .zip."""
    xlsx = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    if qual == "geral":
        return excel(f), nome_do_arquivo(f, qual), xlsx
    if qual == "supervisao":
        return excel_supervisao(f), nome_do_arquivo(f, qual), xlsx
    if qual in ("ps_faltas", "ps_extras"):
        return arquivo_ps(f[qual]), nome_do_arquivo(f, qual), "text/plain"
    if qual == "dre":
        return zip_dre(f, f.get("ausencias_dre") or {}), nome_do_arquivo(f, qual), "application/zip"
    if qual == "ps_extras_mes":
        return arquivo_ps_mes(f.get(qual) or []), nome_do_arquivo(f, qual), "text/plain"
    if qual == "zip":
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
            for q in ("geral", "ps_faltas", "ps_extras"):
                conteudo, nome, _ = arquivo(f, q)
                z.writestr(nome, conteudo)
        return buf.getvalue(), nome_do_arquivo(f, qual), "application/zip"
    if qual in PARTES:
        return excel(f, so=qual), nome_do_arquivo(f, qual), xlsx
    raise ErroDeValidacao("arquivo desconhecido", campo="arquivo")
