# -*- coding: utf-8 -*-
"""
A PONTE DO WHATSAPP — números de WhatsApp conectados pelo próprio sistema,
sem o Z-API (pedido do dono em 13/12/2026).

Como funciona, em uma linha: cada número é pareado UMA vez pelo QR Code (como o
WhatsApp Web) e a ponte fica conectada a ele por dentro do serviço do Render,
sem aba aberta em lugar nenhum.

  armazem.py   o banco: os números, a senha de uso de cada um, as mensagens
  motor.py     a conversa com o WhatsApp (biblioteca `neonize`), um número por
               conexão; traduz o que chega para o formato do armazém
  gerente.py   quem liga e desliga as conexões dentro do serviço; garante que
               só UM processo conecta cada número (trava no Postgres)
  api_zapi.py  o endereço que imita o Z-API (send-text, send-image,
               send-document, status, chats): quem fala com o Z-API passa a
               falar com a ponte trocando a variável ZAPI_BASE_URL
  tela.py      a aba "Números do WhatsApp" em ERP › Mensagens

⚠️ A ponte NASCE DESLIGADA. Sem a variável PONTE_WHATSAPP=1 no Render nada
conecta, e o resto do serviço não percebe que ela existe. Ver o README da
mensageria, seção "A ponte do WhatsApp".
"""
