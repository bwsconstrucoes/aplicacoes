"""Toda tela do ERP tem de COMPILAR.

Em 12/12/2026 a tela da Sincronia OMIE passou na suíte inteira e não abria:
um "${" seguido de "{" dentro do JavaScript é lido pelo Jinja como o começo
de uma expressão dele, e a página caía com erro 500. O teste do JavaScript
lê o arquivo cru e não percebe; só quem abria a tela via. Este teste compila
cada tela, que é o primeiro passo que o servidor dá ao abrir uma.
"""
import os

import pytest
from jinja2 import Environment, FileSystemLoader

PASTA = os.path.join(os.path.dirname(__file__), "..", "app", "apps", "erp", "templates")
TELAS = sorted(f for f in os.listdir(PASTA) if f.endswith(".html"))


@pytest.mark.parametrize("tela", TELAS)
def test_a_tela_compila(tela):
    Environment(loader=FileSystemLoader(PASTA)).get_template(tela)
