# -*- coding: utf-8 -*-
"""
Instala retry global com backoff em 429/5xx para TODAS as chamadas gspread.

A service account é compartilhada entre os apps do monorepo; sob carga o Sheets
devolve 429 ('Read/Write requests per minute per user'). Importar este módulo já
aplica o patch (idempotente) — não é preciso mexer em cada chamada.

⚠️ AS RE-TENTATIVAS PODEM TER PRAZO (21/12/2026) — e por padrão NÃO TÊM.

Insistir seis vezes dormindo até 65 s entre elas é o comportamento certo para
trabalho de fundo, e foi exatamente o que parou a empresa inteira em
21/12/2026: o Google respondeu 503 e a insistência aconteceu DENTRO de um
pedido da web, segurando uma linha de atendimento por 19 min e 20 s.

Quem atende pedido da web embrulha o trecho em `with gspread_retry.prazo(60):`.
Passado o prazo, a próxima espera não acontece e o erro do Google sobe na hora,
em vez de dormir mais. O prazo vale SÓ para a thread que o pediu e SÓ enquanto
o `with` estiver aberto — nenhum outro app muda de comportamento.
"""
from __future__ import annotations
import logging
import threading
import time
from contextlib import contextmanager
from gspread.http_client import HTTPClient
from gspread.exceptions import APIError

logger = logging.getLogger(__name__)

_RETRYABLE = (429, 500, 502, 503, 504)
_MAX_TENTATIVAS = 6
_MAX_429 = 3  # 1 chamada + 2 re-tentativas (esperas de 30s e 65s)


def _local() -> threading.local:
    """O prazo mora na CLASSE do gspread, não numa variável deste módulo.

    ⚠️ De propósito: este arquivo é importado por DOIS nomes diferentes no
    monorepo — `gspread_retry` (o emissaonf põe a pasta no sys.path) e
    `app.apps.emissaonf.gspread_retry`. São duas cópias do módulo, com
    variáveis separadas. A classe `HTTPClient` é uma só, então guardar o prazo
    nela garante que quem põe e quem lê estejam falando do mesmo prazo.
    """
    local = getattr(HTTPClient, "_bws_prazo", None)
    if local is None:
        local = threading.local()
        HTTPClient._bws_prazo = local
    return local


def _sobra() -> float | None:
    """Segundos que ainda sobram do prazo desta thread; None quando não há prazo."""
    fim = getattr(_local(), "fim", None)
    return None if fim is None else fim - time.monotonic()


@contextmanager
def prazo(segundos: float):
    """Põe prazo nas re-tentativas do gspread desta thread.

    A primeira tentativa SEMPRE acontece — o prazo corta as esperas, não a
    chamada. Prazo dentro de prazo vale o mais apertado dos dois.
    """
    local = _local()
    anterior = getattr(local, "fim", None)
    novo = time.monotonic() + float(segundos)
    local.fim = novo if anterior is None else min(anterior, novo)
    try:
        yield
    finally:
        local.fim = anterior


def _status(e: APIError):
    code = getattr(e, "code", None)
    if code in (None, -1):
        resp = getattr(e, "response", None)
        code = getattr(resp, "status_code", None)
    return code


def instalar() -> None:
    if getattr(HTTPClient, "_bws_retry", False):
        return
    _orig = HTTPClient.request

    def request(self, *args, **kwargs):
        atraso = 1.0
        tent_429 = 0
        ultima = None
        for _ in range(_MAX_TENTATIVAS):
            try:
                return _orig(self, *args, **kwargs)
            except APIError as e:
                st = _status(e)
                if st not in _RETRYABLE:
                    raise
                ultima = e
                try:
                    ra = e.response.headers.get("Retry-After")
                except Exception:
                    ra = None
                ra_f = float(ra) if (ra and str(ra).replace(".", "", 1).isdigit()) else None

                if st == 429:
                    # Quota é POR MINUTO — retry de 1s é inútil. Espera a janela
                    # seguinte: 30s na 1ª re-tentativa, 65s na 2ª, depois desiste.
                    tent_429 += 1
                    if tent_429 >= _MAX_429:
                        raise
                    espera = min(max(ra_f or 0.0, 30.0 if tent_429 == 1 else 65.0), 65)
                else:
                    espera = min(ra_f if ra_f is not None else atraso, 30)
                    atraso = min(atraso * 2, 16)

                sobra = _sobra()
                if sobra is not None and sobra <= espera:
                    logger.warning(
                        f"[gspread] Google respondeu {st} e a próxima espera é de "
                        f"{espera:.0f} s, mas só sobram {max(sobra, 0):.0f} s do "
                        f"prazo — desistindo agora em vez de dormir.")
                    raise
                time.sleep(espera)
        if ultima is not None:
            raise ultima

    HTTPClient.request = request
    HTTPClient._bws_retry = True


instalar()
