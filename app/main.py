import logging
import os
from flask import Flask
from app.apps.pdf_processor import bp as pdf_bp
from app.apps.encurtador import bp as encurtador_bp
from app.apps.email_financeiro import bp as email_financeiro_bp
from app.apps.sheets_sync import bp as sheets_sync_bp
from app.apps.atualizaspbotao import bp as atualizaspbotao_bp
from app.apps.validasp import bp as validasp_bp
from app.apps.chatbot import bp as chatbot_bp
from app.apps.baixabradesco import bp as baixabradesco_bp
from app.apps.sync_logs        import bp as sync_logs_bp
from app.apps.processarnovasp  import bp as processarnovasp_bp
from app.apps.emissaonf        import bp as emissao_bp            # ← emissão NFS-e
from app.apps.telegram         import bp as telegram_bp           # ← NOVO (bot Telegram / autocadastro)
from app.apps.erp              import bp as erp_bp               # ← ERP financeiro (Postgres)
from app.apps.conector        import conector_bp                 # ← Balcão de consulta para a IA (só leitura)

# O painel entra por importação PROTEGIDA, diferente dos demais. Ele é o módulo
# mais novo e o único que depende de biblioteca de dados (pandas/pyarrow) na hora
# de atualizar. Se algo faltar no ambiente, o certo é o painel ficar fora do ar
# sozinho — não levar junto os outros 14 módulos que estão em produção.
try:
    from app.apps.painel import bp as painel_bp      # ← Painel financeiro OMIE
except Exception as _erro_painel:                     # noqa: BLE001
    painel_bp = None
    logging.getLogger(__name__).exception(
        "Painel OMIE não carregou (%s). Os demais módulos seguem normalmente.",
        _erro_painel)

# Mesma proteção, mesma razão: a Análise de SPs é o módulo mais novo e depende
# de banco e de Google. Se algo faltar, ela fica fora do ar sozinha em vez de
# levar junto os 15 módulos que estão em produção.
try:
    from app.apps.analisesps import bp as analisesps_bp   # ← Análise de SPs
except Exception as _erro_analisesps:                     # noqa: BLE001
    analisesps_bp = None
    logging.getLogger(__name__).exception(
        "Análise de SPs não carregou (%s). Os demais módulos seguem normalmente.",
        _erro_analisesps)

# Mesma proteção: o ponto eletrônico (REP-P) fala com o banco do ERP e com o
# Google Drive. Se algo faltar, ele fica fora do ar sozinho — não leva os
# outros 16 módulos junto.
try:
    from app.apps.ponto import bp as ponto_bp               # ← Ponto eletrônico (REP-P)
except Exception as _erro_ponto:                           # noqa: BLE001
    ponto_bp = None
    logging.getLogger(__name__).exception(
        "Ponto eletrônico não carregou (%s). Os demais módulos seguem normalmente.",
        _erro_ponto)

# Mesma proteção: a ponte do WhatsApp (13/12/2026) depende de uma biblioteca
# compilada (neonize). O endereço dela é importado aqui; a biblioteca, só
# quando um número conecta. Se algo faltar, a ponte fica fora sozinha.
try:
    from app.apps.mensageria.ponte.api_zapi import bp as ponte_bp   # ← Ponte do WhatsApp (imita o Z-API)
except Exception as _erro_ponte:                                   # noqa: BLE001
    ponte_bp = None
    logging.getLogger(__name__).exception(
        "Ponte do WhatsApp não carregou (%s). Os demais módulos seguem normalmente.",
        _erro_ponte)


def create_app():
    app = Flask(__name__)
    # Chave de sessão — usada pelo login do ERP. Defina ERP_SECRET_KEY no Render.
    app.secret_key = os.getenv("ERP_SECRET_KEY") or os.getenv("SECRET_KEY") or "bws-erp-dev"

    app.register_blueprint(pdf_bp)
    app.register_blueprint(encurtador_bp)
    app.register_blueprint(email_financeiro_bp,  url_prefix="/api/email_financeiro")
    app.register_blueprint(sheets_sync_bp,        url_prefix="/api/sheets_sync")
    app.register_blueprint(atualizaspbotao_bp,    url_prefix="/api/atualizaspbotao")
    app.register_blueprint(validasp_bp,           url_prefix="/api/validasp")
    app.register_blueprint(chatbot_bp,            url_prefix="/api/chatbot")
    app.register_blueprint(baixabradesco_bp,      url_prefix="/api/baixabradesco")
    app.register_blueprint(sync_logs_bp,          url_prefix="/api/sync_logs")
    app.register_blueprint(processarnovasp_bp,    url_prefix="/api/processarnovasp")
    app.register_blueprint(emissao_bp,            url_prefix="/emissao")
    # SEM url_prefix: as rotas já trazem o prefixo /telegram embutido no módulo
    # (/telegram/webhook e /telegram/health).
    app.register_blueprint(telegram_bp)                                             # ← NOVO
    # SEM url_prefix: as rotas do ERP já trazem /erp embutido no módulo
    # (/erp, /erp/entrar, /erp/api/... e /erp/health).
    app.register_blueprint(erp_bp)
    # ⚑ O BALCÃO DE CONSULTA PARA A IA (17/12/2026). As rotas já trazem
    # /conector embutido. Registrar o endereço NÃO abre acesso nenhum: sem a
    # variável CONECTOR_SECRET no ambiente, toda chamada é recusada com 401.
    app.register_blueprint(conector_bp)
    # SEM url_prefix: as rotas do painel já trazem /painel embutido no módulo.
    if painel_bp is not None:
        app.register_blueprint(painel_bp)
    # SEM url_prefix: as rotas já trazem /analisesps embutido no módulo.
    if analisesps_bp is not None:
        app.register_blueprint(analisesps_bp)
    # SEM url_prefix: as rotas já trazem /ponto embutido no módulo.
    if ponto_bp is not None:
        app.register_blueprint(ponto_bp)
    # As rotas já trazem /ponte embutido. Registrar o endereço NÃO conecta
    # número nenhum: quem conecta é o gancho do gunicorn, e só com PONTE_WHATSAPP=1.
    if ponte_bp is not None:
        app.register_blueprint(ponte_bp)

    # A medição da lentidão (31/10/2026, app/lentidao.py): só escreve no log o pedido que passa de 3 s e quando as
    # 4 linhas de atendimento estão tomadas — nada muda nas telas.
    from app import lentidao
    lentidao.ligar(app)

    @app.route("/")
    def index():
        return {
            "status": "ok",
            "modules": [
                "pdf_processor", "encurtador", "email_financeiro",
                "sheets_sync", "atualizaspbotao", "validasp",
                "chatbot", "baixabradesco", "sync_logs", "processarnovasp",
                "emissao", "telegram", "erp", "conector",
            ] + (["painel"] if painel_bp is not None else [])
              + (["analisesps"] if analisesps_bp is not None else [])
              + (["ponto"] if ponto_bp is not None else [])
              + (["ponte_whatsapp"] if ponte_bp is not None else [])
        }

    return app


app = create_app()

if __name__ == "__main__":
    port = int(os.getenv("PORT", 5000))
    app.run(host="0.0.0.0", port=port)
