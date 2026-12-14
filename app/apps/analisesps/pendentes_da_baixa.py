"""O que a planilha tem PENDENTE DE BAIXA — a aba que o robô da baixa lê (02/12/2026).

O dono, na tela de Comprovantes: *"era interessante se tivesse aqui uma tela que eu
clicasse e visualizasse as informações que estão na planilha pendentes de baixa.
Imagina, eu tenho um determinado comprovante que não está baixando, aí eu visualizar
na tela o que é que está lá na planilha para baixar. Porque aí, de repente, o problema
é regra nova que tem que criar, aí eu já copio a planilha, pego o link do comprovante e
já jogo no chat para a gente entender por que não baixou."*

⚠️ A FONTE É A MESMA DO ROBÔ: a aba enxuta "baixabradesco" (as SPs em Agendar,
Agendado e Falha, com as colunas da SPsBD), lida pela própria função dele
(`baixabradesco.sheets.load_baixabradesco_values`). Não a cópia do banco: o que
importa no diagnóstico é o que o robô viu. Custa UMA leitura ao Google por abertura,
guardada por um minuto.

Para um comprovante, a janela põe no alto os CANDIDATOS — mesmo valor, ou um nome em
comum com quem recebeu — e o botão "Copiar para o chat" junta o comprovante e esses
candidatos num texto só.
"""
from __future__ import annotations

import re
import time
import unicodedata

# O cabeçalho da aba → a chave daqui. Os nomes são os da SPsBD (os mesmos que o robô
# usa em `row_to_sp_record`); a coluna que faltar fica vazia.
COLUNAS = [
    ("sp", ("ID",)),
    ("credor", ("Nome do Credor",)),
    ("documento", ("CPF/CNPJ",)),
    ("valor", ("Valor Total",)),
    ("vencimento", ("Vencim.", "Vencimento")),
    ("forma", ("Tipo de Pagamento",)),
    ("agendado", ("Agendado",)),
    ("conta", ("Conta Pagamento",)),
    ("codigo_barras", ("Código de Barras",)),
    ("info_pgt", ("Info de Pgt",)),
    ("descricao", ("Descrição da Despesa",)),
]
ROTULOS = {"sp": "SP", "credor": "Credor", "documento": "CPF/CNPJ", "valor": "Valor",
           "vencimento": "Vencimento", "forma": "Forma", "agendado": "Agendado",
           "conta": "Conta pagamento", "codigo_barras": "Código de barras",
           "info_pgt": "Info de pgt", "descricao": "Descrição"}

VALIDADE = 60
_GUARDADO: dict = {}


def _sem_acento(texto) -> str:
    return "".join(c for c in unicodedata.normalize("NFD", str(texto or ""))
                   if unicodedata.category(c) != "Mn").upper()


def montar(valores: list) -> list[dict]:
    """PURA. As linhas cruas da aba (com o cabeçalho na primeira) viram dicionários."""
    if not valores:
        return []
    cabeca = [" ".join(str(c or "").split()) for c in valores[0]]
    posicao = {}
    for chave, nomes in COLUNAS:
        for nome in nomes:
            if nome in cabeca:
                posicao[chave] = cabeca.index(nome)
                break
    linhas = []
    for crua in valores[1:]:
        linha = {chave: (str(crua[i]).strip() if i < len(crua) else "")
                 for chave, i in posicao.items()}
        for chave, _ in COLUNAS:
            linha.setdefault(chave, "")
        if linha["sp"]:
            linhas.append(linha)
    return linhas


def ler() -> list[dict]:
    """As linhas pendentes da aba do robô, guardadas por um minuto."""
    agora = time.monotonic()
    if _GUARDADO and agora - _GUARDADO["em"] < VALIDADE:
        return _GUARDADO["linhas"]
    from app.apps.baixabradesco.sheets import load_baixabradesco_values
    linhas = montar(load_baixabradesco_values())
    _GUARDADO.update(em=agora, linhas=linhas)
    return linhas


def _numero(texto):
    from .formatos import para_numero
    try:
        return para_numero(texto)
    except Exception:  # noqa: BLE001
        return None


def _palavras(texto) -> set:
    """As palavras que identificam alguém (4 letras ou mais, sem as de empresa)."""
    comuns = {"LTDA", "EIRELI", "COMERCIO", "SERVICOS", "SERVICO", "MATERIAIS", "DE",
              "DA", "DO", "DOS", "DAS", "EPP", "BRASIL", "CONSTRUCAO", "COMERCIAL"}
    return {p for p in re.findall(r"[A-Z0-9]{4,}", _sem_acento(texto)) if p not in comuns}


def candidatos(linhas: list, valor="", nome="") -> list[dict]:
    """PURA. As linhas que podem ser do comprovante: o mesmo valor, ou um nome em
    comum com quem recebeu. Cada uma diz por que entrou (`porque`); o mesmo valor
    vem antes."""
    alvo = _numero(valor)
    palavras = _palavras(nome)
    saida = []
    for linha in linhas:
        motivos = []
        if alvo is not None and _numero(linha["valor"]) == alvo:
            motivos.append("mesmo valor")
        comum = palavras & _palavras(linha["credor"])
        if comum:
            motivos.append("nome: " + ", ".join(sorted(comum)).lower())
        if motivos:
            saida.append({**linha, "porque": " · ".join(motivos),
                          "mesmo_valor": "mesmo valor" in motivos})
    saida.sort(key=lambda l: (not l["mesmo_valor"], l["credor"]))
    return saida


def texto_para_o_chat(comprovante: dict | None, linhas: list) -> str:
    """O texto do botão "Copiar para o chat": o comprovante e as linhas da planilha,
    em colunas separadas por tabulação (cola como tabela)."""
    partes = []
    if comprovante:
        partes.append("COMPROVANTE QUE NÃO BAIXOU")
        for rotulo, chave in (("Arquivo", "arquivo"), ("Página", "pagina"),
                              ("Situação", "rotulo"), ("SP", "sp_id"), ("Valor", "valor"),
                              ("Quem recebeu", "recebedor"), ("Por quê", "motivo"),
                              ("Link do comprovante", "link")):
            if comprovante.get(chave):
                partes.append(f"{rotulo}: {comprovante[chave]}")
        partes.append("")
        partes.append(f"NA PLANILHA, PENDENTES DE BAIXA ({len(linhas)} candidata(s))")
    else:
        partes.append(f"NA PLANILHA, PENDENTES DE BAIXA ({len(linhas)})")
    chaves = [c for c, _ in COLUNAS] + (["porque"] if comprovante else [])
    partes.append("\t".join(ROTULOS.get(c, "Por que entrou") for c in chaves))
    for linha in linhas:
        partes.append("\t".join(" ".join(str(linha.get(c) or "").split()) for c in chaves))
    return "\n".join(partes)
