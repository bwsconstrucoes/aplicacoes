# -*- coding: utf-8 -*-
"""
Para onde vão as chamadas "do Z-API": o Z-API de verdade ou a PONTE própria.

Desde 13/12/2026 o sistema tem a sua própria ponte com o WhatsApp
(`app/apps/mensageria/ponte/`), que responde nos mesmos caminhos do Z-API.
Este arquivo é o ÚNICO lugar que decide o endereço — os cinco que falam com o
Z-API (notificador, chatbot, baixa Bradesco, ValidaSP, emissão de NFS-e)
perguntam aqui.

  * Sem `ZAPI_BASE_URL` no Render: tudo exatamente como antes — Z-API, com as
    credenciais que cada um já usa (as do Render ou as que o Make manda).
  * Com `ZAPI_BASE_URL=https://<serviço>/ponte`: tudo vai para a ponte, SEMPRE
    com as credenciais do Render (`ZAPI_INSTANCE_ID` e `ZAPI_API_TOKEN`, que
    passam a ser as do número na ponte). As que o Make manda no corpo do pedido
    são ignoradas, porque são do Z-API e a ponte não as reconhece.

Voltar ao Z-API é apagar `ZAPI_BASE_URL` e repor as duas credenciais antigas.
"""
from __future__ import annotations

import os

ZAPI_OFICIAL = "https://api.z-api.io"


def endereco_base() -> str:
    return (os.environ.get("ZAPI_BASE_URL", "").strip() or ZAPI_OFICIAL).rstrip("/")


def usando_ponte() -> bool:
    return endereco_base() != ZAPI_OFICIAL


def url_da_instancia(instancia: str | None = None, token: str | None = None) -> str:
    """`https://…/instances/<id>/token/<token>`, sem barra no fim."""
    if usando_ponte() or not (instancia and token):
        instancia = os.environ.get("ZAPI_INSTANCE_ID", "").strip() if usando_ponte() or not instancia else instancia
        token = ((os.environ.get("ZAPI_API_TOKEN", "").strip() or os.environ.get("ZAPI_INSTANCE_TOKEN", "").strip())
                 if usando_ponte() or not token else token)
    return f"{endereco_base()}/instances/{(instancia or '').strip()}/token/{(token or '').strip()}"
