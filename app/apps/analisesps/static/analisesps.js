// ---------------------------------------------------------------------------
// AGENDAR BANCO (20/12/2026) — o pedido ao Robô Bradesco v3. O servidor confere
// as travas, marca "Agendando" na planilha e põe o pedido na pasta do robô.
// Esta função só pergunta, manda e conta o que aconteceu com cada SP.
// ---------------------------------------------------------------------------
async function agendarNoBanco(url, ids) {
  if (!confirm(`Agendar no banco ${ids.length} SP(s)?\n\nO pedido vai direto ao robô `
               + `do Bradesco, que agenda na hora. A coluna Agendado fica "Agendando" `
               + `até o robô responder (Agendado, verificar ou falhaagendar).`)) return false;
  const r = await fetch(url, {method: "POST", headers: {"Content-Type": "application/json"},
                              body: JSON.stringify({ids: ids})});
  const d = await r.json();
  const presas = (d.presas || []).map(p => `• SP ${p.id}: ${(p.motivos || []).join("; ")}`);
  if (!d.ok && !(d.enviadas || []).length) {
    alert((d.erro || "Não deu certo.") + (presas.length ? "\n\n" + presas.join("\n") : ""));
    return false;
  }
  alert(`${d.enviadas.length} SP(s) enviada(s) ao robô (pedido ${d.pedido}).`
        + (presas.length ? `\n\nNão foram (${presas.length}):\n` + presas.join("\n") : ""));
  return true;
}

// ---------------------------------------------------------------------------
// A BARRA DE AÇÕES — uma só por tela, para o que estiver marcado.
//
// Antes cada tabela do Lote tinha a sua barra: com seis grupos, seis barras de
// botões iguais, e cada uma só enxergava o próprio grupo. Agora a marcação é
// da TELA — marcar em grupos diferentes e agendar tudo de uma vez é uma ação
// só. É como era no Streamlit, que tinha uma barra fixa no alto valendo para a
// seleção inteira.
//
// Sem biblioteca: são cem linhas. Cada biblioteca nova é peso que a instância
// de 2 GB divide com quinze outros módulos.
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// A TELA VOLTA COMO ESTAVA: rolagem e caixinhas marcadas
//
// Pedido do dono: "e como se eu tivesse duas abas do navegador, alternando
// entre Solicitacoes e o Lote". A tela guardada ja volta na hora (ver o
// `Cache-Control` no `web.py`), mas voltava no TOPO e sem as marcacoes — e
// quem marcou vinte SPs, foi conferir uma no Lote e voltou, remarcava tudo.
//
// Fica na memoria da ABA (`sessionStorage`), nao no computador: fechou a aba,
// acabou. E a chave inclui o ENDERECO INTEIRO, com o filtro — mudou o filtro,
// as marcacoes de antes nao voltam, porque sao de outra lista.
//
// Meia hora de validade para nao ressuscitar uma selecao esquecida.
// ---------------------------------------------------------------------------
const LEMBRAR = {
  minutos: 30,
  chave(que) { return "analisesps:" + que + ":" + location.pathname + location.search; },
  ler(que) {
    try {
      const cru = sessionStorage.getItem(this.chave(que));
      if (!cru) return null;
      const guardado = JSON.parse(cru);
      if (Date.now() - (guardado.quando || 0) > this.minutos * 60000) return null;
      return guardado.valor;
    } catch (e) { return null; }
  },
  gravar(que, valor) {
    try {
      sessionStorage.setItem(this.chave(que),
                             JSON.stringify({valor: valor, quando: Date.now()}));
    } catch (e) { /* aba anonima, ou memoria cheia: seguir sem lembrar */ }
  },
  esquecer(que) {
    try { sessionStorage.removeItem(this.chave(que)); } catch (e) {}
  },
};

// ---------------------------------------------------------------------------
// O LINK DA ABA APONTA PARA A TELA COMO ELA ESTAVA
//
// ERA ISTO QUE FAZIA O CACHE NAO SERVIR PARA NADA, e so apareceu quando o
// dono disse "nao senti diferenca nenhuma". O link do menu aponta para
// `/analisesps/solicitacoes`, SEM filtro. O servidor recebe isso, ve que ha
// filtro guardado, e REDIRECIONA para `/analisesps/solicitacoes?...&f=1`.
//
// Ou seja: toda troca de aba ia ao servidor de qualquer jeito, e a copia
// guardada — que fica sob o endereco COM filtro — nunca era alcancada. O
// cache existia; o menu passava por fora dele.
//
// Aqui o link do menu e reescrito para o endereco que a pessoa realmente
// usou. Sem redirecionamento, e o navegador serve a tela guardada na hora.
//
// Fica no navegador, e nao no servidor, de proposito: montar esses links no
// servidor custaria uma consulta a mais em TODA tela, inclusive nas que nao
// tem filtro nenhum — pagar em todas para economizar em duas.
// ---------------------------------------------------------------------------
(function () {
  const TELAS_COM_FILTRO = ["/analisesps/solicitacoes", "/analisesps/relatorio"];
  const chave = caminho => "analisesps:endereco:" + caminho;

  try {
    // 1. Se esta tela tem filtro na barra de enderecos, guarda o endereco.
    if (TELAS_COM_FILTRO.includes(location.pathname)
        && location.search.includes("f=1")) {
      sessionStorage.setItem(chave(location.pathname),
                             location.pathname + location.search);
    }
    // 2. E aponta os links do menu para o endereco guardado de cada tela.
    document.querySelectorAll("a.topo-aba").forEach(link => {
      const caminho = new URL(link.href, location.origin).pathname;
      if (!TELAS_COM_FILTRO.includes(caminho)) return;
      const guardado = sessionStorage.getItem(chave(caminho));
      if (guardado) link.href = guardado;
    });
  } catch (e) { /* aba anonima: segue com os links normais */ }
})();


// ---------------------------------------------------------------------------
// O LOTE GUARDADO NAO PODE FICAR ATRASADO
//
// O Lote agora fica guardado no navegador por cinco minutos, como as telas de
// leitura — e por isso ir e voltar entre ele e as Solicitacoes e imediato.
//
// So que o Lote e a tela onde se ALTERA coisa. Se a copia guardada aparecesse
// DEPOIS de uma salvada, ela mostraria o lote sem o que a pessoa acabou de
// fazer — e ela poderia salvar por cima do proprio trabalho. Seria pior do
// que a lentidao que estamos consertando.
//
// A regra do HTTP diz que um POST apaga a copia guardada do endereco, e todo
// salvamento do Lote e um POST para o proprio endereco. Mas depender de o
// navegador cumprir isso, quando o preco de nao cumprir e perder trabalho, e
// aposta que nao vale.
//
// Entao: a tela carrega a HORA em que o lote foi salvo. Guardamos aqui a
// ultima hora vista. Se a tela em frente veio DO CACHE e traz hora diferente
// da ultima vista, ela esta atrasada e se recarrega sozinha, uma vez.
//
// "Veio do cache" e conferido pelo tamanho transferido: zero bytes na rede
// significa que o navegador serviu a copia guardada. Sem essa condicao, a
// tela que volta de uma salvada — que e nova e traz hora nova — se
// recarregaria a toa a cada salvamento.
// ---------------------------------------------------------------------------
(function () {
  const cartao = document.getElementById("cartao-lote");
  if (!cartao) return;

  const CHAVE = "analisesps:lote:salvo-em";
  const JA_RECARREGOU = "analisesps:lote:recarregou";
  const agora = cartao.dataset.loteEm || "";

  try {
    const nav = performance.getEntriesByType("navigation")[0];
    const doCache = !!nav && nav.transferSize === 0 && nav.decodedBodySize > 0;
    const ultima = sessionStorage.getItem(CHAVE);

    if (doCache && ultima && agora !== ultima
        && sessionStorage.getItem(JA_RECARREGOU) !== ultima) {
      // Marca ANTES de recarregar: se a recarga trouxer a mesma hora velha
      // (servidor fora do ar, por exemplo), nao entra em ciclo.
      sessionStorage.setItem(JA_RECARREGOU, ultima);
      location.reload();
      return;
    }
    sessionStorage.setItem(CHAVE, agora);
    sessionStorage.removeItem(JA_RECARREGOU);
  } catch (e) { /* aba anonima: segue com a tela como veio */ }
})();


// ---------------------------------------------------------------------------
// O BOTAO DE ATUALIZAR, ao lado da hora da base
//
// Era preciso ir a Configuracoes so para aperta-lo. Quem olha a hora da base e
// acha que esta velha quer atualizar ALI, nao noutra tela.
// ---------------------------------------------------------------------------
(function () {
  const botao = document.getElementById("btn-atualizar-base");
  if (!botao) return;
  botao.addEventListener("click", async () => {
    botao.disabled = true;
    const rotulo = botao.textContent;
    botao.textContent = "Atualizando…";
    try {
      const r = await fetch(botao.dataset.url, {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({modo: "sincronizar"})
      });
      const d = await r.json();
      if (!d.ok) {
        alert(d.erro || "Não consegui iniciar a atualização.");
        return;
      }
      // A atualizacao roda num processo separado: nao adianta esperar aqui.
      // A busca de 90 em 90 segundos avisa quando a base mudar.
      botao.textContent = "Atualizando…";
      alert("Atualização iniciada. Ela roda no servidor — pode continuar "
            + "trabalhando. Quando a base mudar, aparece o aviso para "
            + "recarregar.");
    } catch (e) {
      alert("Falhou a comunicação com o servidor: " + e);
    } finally {
      botao.disabled = false;
      botao.textContent = rotulo;
    }
  });
})();


// A ROLAGEM. Guardada enquanto se rola, e nao so ao sair: sair da tela pode
// ser fechar a aba, e ai nao ha momento de despedida.
(function () {
  let relogio = null;
  window.addEventListener("scroll", () => {
    clearTimeout(relogio);
    relogio = setTimeout(() => LEMBRAR.gravar("rolagem", window.scrollY), 150);
  }, {passive: true});

  window.addEventListener("DOMContentLoaded", () => {
    const onde = LEMBRAR.ler("rolagem");
    // Só repõe se houver para onde rolar — numa tela que encolheu, rolar para
    // um ponto que não existe mais deixa a pessoa olhando o vazio.
    if (onde && document.body.scrollHeight > onde + window.innerHeight / 2) {
      window.scrollTo(0, onde);
    }
  });
})();


(function () {
  const barra = document.getElementById("barra-acoes");
  if (!barra) return;

  // DEPOIS DE AGIR, A TELA SE REFAZ. Quase sempre é recarregar; a tela que é
  // resultado de um formulário (a conferência do Bradesco, 11/11/2026) define
  // `window.recarregarTela` — recarregar ali faria o navegador perguntar se
  // reenvia o formulário.
  const recarregar = () => (typeof window.recarregarTela === "function"
      ? window.recarregarTela() : location.reload());

  const marcas = () => Array.from(document.querySelectorAll("input.marca"));

  // O que identifica a linha para a memoria da marcacao. No Lote e a chave da
  // linha (grupo + posicao + SP), porque la a mesma SP pode aparecer duas
  // vezes; nas Solicitacoes nao ha chave e vale o numero, que ja e unico.
  const chaveDaLinha = c => c.dataset.chave || c.value;
  const marcadas = () => marcas().filter(c => c.checked);

  const moeda = v => v.toLocaleString("pt-BR",
      {style: "currency", currency: "BRL"});

  function atualizar() {
    const sel = marcadas();
    const total = sel.reduce(
        (soma, c) => soma + (parseFloat(c.dataset.valor || "0") || 0), 0);

    const quantos = document.getElementById("ba-quantos");
    const valor = document.getElementById("ba-valor");
    if (quantos) {
      quantos.textContent = sel.length === 0 ? "Nenhuma SP marcada"
          : sel.length + (sel.length === 1 ? " SP marcada" : " SPs marcadas");
    }
    if (valor) valor.textContent = moeda(total);

    // O TOTAL POR CONTA do que está marcado. É por conta que o dinheiro sai,
    // então é este número que diz se a remessa cabe — o total geral só diz se
    // ela é grande. Ordenado do maior para o menor: com seis contas, a que
    // importa é a que concentra.
    const contas = document.getElementById("ba-contas");
    if (contas) {
      const soma = new Map();
      sel.forEach(c => {
        const nome = (c.dataset.conta || "").trim() || "(sem conta)";
        soma.set(nome, (soma.get(nome) || 0)
                 + (parseFloat(c.dataset.valor || "0") || 0));
      });
      const partes = Array.from(soma.entries()).sort((a, b) => b[1] - a[1]);
      contas.textContent = partes
          .map(([nome, v]) => nome + ": " + moeda(v)).join("  ·  ");
      // Uma conta só não acrescenta nada ao total que já está acima.
      contas.hidden = partes.length < 2;
    }

    barra.classList.toggle("tem-selecao", sel.length > 0);

    marcas().forEach(c => c.closest("tr").classList.toggle("marcada", c.checked));

    // "Marcar todas" de cada grupo reflete o estado real do grupo dela.
    document.querySelectorAll("input.marcar-todas").forEach(t => {
      const grupo = t.dataset.grupo;
      const doGrupo = grupo === undefined ? marcas()
          : marcas().filter(c => c.dataset.grupo === grupo);
      const marcadasNo = doGrupo.filter(c => c.checked).length;
      t.checked = doGrupo.length > 0 && marcadasNo === doGrupo.length;
      t.indeterminate = marcadasNo > 0 && marcadasNo < doGrupo.length;
    });

    // Botões que só fazem sentido com algo marcado.
    barra.querySelectorAll("[data-precisa-selecao]").forEach(b => {
      b.disabled = sel.length === 0;
    });

    // E guarda o que está marcado, para a volta a esta tela trazer tudo de
    // novo. Vazio é apagado em vez de guardado: uma lista vazia guardada
    // sobrescreveria a marcação de uma volta anterior.
    //
    // GUARDA A CHAVE DA LINHA, NAO O NUMERO DA SP. No Lote a mesma SP pode
    // estar em dois grupos, e guardar o numero fazia a volta marcar as duas -
    // o dono relatou em 11/09/2026: "esta bagunçando".
    if (sel.length) LEMBRAR.gravar("marcadas", sel.map(chaveDaLinha));
    else LEMBRAR.esquecer("marcadas");
  }

  function reporMarcacao() {
    const guardadas = LEMBRAR.ler("marcadas");
    if (!guardadas || !guardadas.length) return;
    const querem = new Set(guardadas);
    let repostas = 0;
    marcas().forEach(c => {
      if (querem.has(chaveDaLinha(c))) { c.checked = true; repostas += 1; }
    });
    // A barra do alto mostra quantas e quanto somam — então a marcação
    // reposta nunca é invisível, e nenhum botão age sobre ela sem confirmar.
    if (repostas) atualizar();
  }

  document.querySelectorAll("input.marcar-todas").forEach(t => {
    t.addEventListener("change", () => {
      const grupo = t.dataset.grupo;
      const alvo = grupo === undefined ? marcas()
          : marcas().filter(c => c.dataset.grupo === grupo);
      alvo.forEach(c => { c.checked = t.checked; });
      atualizar();
    });
  });
  marcas().forEach(c => c.addEventListener("change", atualizar));

  function idsMarcados(minimo) {
    const ids = marcadas().map(c => c.value);
    if (ids.length < (minimo || 1)) {
      alert("Marque ao menos uma SP.");
      return null;
    }
    return ids;
  }

  // AGIR SOBRE A SELECAO APAGA A MEMORIA DELA.
  //
  // A memoria existe para quem SAI da tela e VOLTA: o filtro, a rolagem e as
  // caixinhas voltam como estavam. Mas depois de uma acao a tela recarrega, e
  // repor a marcacao fazia as SPs voltarem marcadas DEPOIS de ja terem sido
  // tratadas. O dono reportou em 11/09/2026: "sao reaplicadas selecoes que ja
  // desmarquei; nao pode retroagir".
  //
  // E nao e so incomodo: uma marcacao que reaparece sozinha convida a agir
  // duas vezes sobre a mesma SP - agendar de novo, mandar ao lote de novo.
  //
  // A tela de QR NAO chama isto de proposito: ela nao altera nada, so abre
  // outra tela, e quem volta de la quer a selecao inteira de volta.
  function selecaoConsumida() {
    try { LEMBRAR.esquecer("marcadas"); } catch (e) { /* aba anonima */ }
  }

  // --- Alterar coluna (status de pagamento e agendamento) ------------------
  barra.querySelectorAll("button[data-coluna]").forEach(botao => {
    botao.addEventListener("click", async () => {
      const ids = idsMarcados();
      if (!ids) return;
      selecaoConsumida();
      const rotulo = botao.dataset.rotulo || botao.textContent.trim();
      const valor = botao.dataset.valor || "";
      const efeito = valor === ""
          ? `APAGAR o agendamento de ${ids.length} SP(s)`
          : `${rotulo}: ${ids.length} SP(s)` + (valor === "Desagendar"
            ? `\n\nSe alguma já foi agendada no banco, EXCLUA o pagamento lá: o robô `
              + `do banco é avisado de que ela pode ser agendada de novo.` : "");
      if (!confirm(`${efeito}.\n\nA alteração vai para a planilha. Confirma?`)) return;

      botao.disabled = true;
      try {
        const r = await fetch(barra.dataset.urlAlterar, {
          method: "POST",
          headers: {"Content-Type": "application/json"},
          body: JSON.stringify({ids: ids, coluna: botao.dataset.coluna,
                                valor: valor, acao: rotulo})
        });
        const d = await r.json();
        // AS PRESAS DO AGENDAR (17/10/2026): uma janela com cada SP e o motivo,
        // e a opção de agendar só as liberadas — em vez de um alerta corrido.
        if (!d.ok && d.presas) { janelaDasPresas(d, rotulo, async liberadas => {
          const r2 = await fetch(barra.dataset.urlAlterar, {
            method: "POST", headers: {"Content-Type": "application/json"},
            body: JSON.stringify({ids: liberadas, coluna: botao.dataset.coluna,
                                  valor: valor, acao: rotulo})});
          const d2 = await r2.json();
          if (!d2.ok) { alert("Não deu certo: " + (d2.erro || "erro desconhecido")); return; }
          recarregar();
        }); return; }
        if (!d.ok) { alert("Não deu certo: " + (d.erro || "erro desconhecido")); return; }
        if (d.aviso) alert("Alterado aqui, mas o envio para a planilha ficou na fila:\n" + d.aviso);
        const falhou = resumoDoComplemento(d.complemento);
        if (falhou) alert(falhou);
        recarregar();
      } catch (e) {
        alert("Falhou a comunicação com o servidor: " + e);
      } finally {
        botao.disabled = false;
      }
    });
  });

  // --- Agendar Banco (20/12/2026) ------------------------------------------
  const btnAgBanco = document.getElementById("ba-agendar-banco");
  if (btnAgBanco) btnAgBanco.addEventListener("click", async () => {
    const ids = idsMarcados();
    if (!ids) return;
    btnAgBanco.disabled = true;
    try {
      if (await agendarNoBanco(barra.dataset.urlAgendarBanco, ids)) {
        selecaoConsumida();
        recarregar();
      }
    } catch (e) { alert("Falhou a comunicação com o servidor: " + e); }
    finally { btnAgBanco.disabled = false; }
  });

  // --- Consultar no Omie (08/10/2026) --------------------------------------
  // O status de cada marcada no Omie, ao lado do que a planilha diz. As PAGAS
  // podem ser marcadas e equalizadas: "Marcar Pago" grava o status e o que o
  // card diz (data, comprovante, conta) e muda a fase do card se preciso.
  // --- Encaminhar pelo WhatsApp (10/10/2026) -------------------------------
  // ENVIO EM LOTE: uma linha resumida por SP, com as caixinhas do que vai
  // dela (informações, anexo, comprovante) — tudo o que existe vem marcado.
  // A mensagem é montada no servidor só na hora de abrir o WhatsApp (o de
  // quem clica). Ver `encaminhar.py`.
  const btnEnc = document.getElementById("ba-encaminhar");
  const dlgEnc = document.getElementById("dialogo-enc");
  if (btnEnc && dlgEnc) {
    const $ = id => document.getElementById(id);
    const esc = t => String(t == null ? "" : t).replace(/[&<>"]/g,
        c => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;"}[c]));
    const postar = async (url, corpo) => {
      const r = await fetch(url, {method: "POST", headers: {"Content-Type": "application/json"},
                                  body: JSON.stringify(corpo)});
      const d = await r.json();
      if (!d.ok) throw new Error(d.erro || ("HTTP " + r.status));
      return d;
    };
    const TIPOS = ["info", "anexo", "comprovante"];
    let idsEnc = [];
    const pintarContatos = (contatos, escolher) => {
      const sel = $("enc-contato");
      const antes = escolher === undefined ? sel.value : escolher;
      sel.innerHTML = '<option value="">Escolher no WhatsApp (contato ou grupo)</option>' +
        contatos.map(c => `<option value="${esc(c.telefone)}">${esc(c.nome)}</option>`).join("");
      if ([...sel.options].some(o => o.value === antes)) sel.value = antes;
    };
    const itens = () => [...$("enc-corpo").querySelectorAll("tr[data-sp]")].map(tr => {
      const item = {id: tr.dataset.sp};
      TIPOS.forEach(t => { const c = tr.querySelector(`input[data-tipo="${t}"]`); item[t] = !!(c && c.checked); });
      return item;
    });
    const conferir = () => {
      const lista = itens();
      const vao = lista.filter(i => i.info || i.anexo || i.comprovante).length;
      $("enc-abrir").disabled = $("enc-copiar").disabled = !vao;
      $("enc-enviar").disabled = !vao || !$("enc-contato").value;
      $("enc-resumo").textContent = vao === lista.length ? "" : `${vao} de ${lista.length} SP(s) vão.`;
      TIPOS.forEach(t => {
        const todas = $("enc-corpo").querySelector(`input[data-todas="${t}"]`);
        const caixas = [...$("enc-corpo").querySelectorAll(`input[data-tipo="${t}"]:not(:disabled)`)];
        if (todas) todas.checked = caixas.length && caixas.every(c => c.checked);
      });
    };
    const mensagem = async () => {
      const campos = [...document.querySelectorAll("#enc-campos input:checked")].map(c => c.value);
      return postar(barra.dataset.urlEncMensagem, {ids: idsEnc, itens: itens(), campos,
                                                   telefone: $("enc-contato").value});
    };
    $("enc-fechar").addEventListener("click", () => dlgEnc.close());
    $("enc-corpo").addEventListener("change", e => {
      const t = e.target.dataset.todas;
      if (t) $("enc-corpo").querySelectorAll(`input[data-tipo="${t}"]:not(:disabled)`)
               .forEach(c => { c.checked = e.target.checked; });
      conferir();
    });
    $("enc-abrir").addEventListener("click", async () => {
      // A janela abre JÁ no clique (senão o navegador a bloqueia) e recebe o
      // endereço quando a mensagem fica pronta.
      const janela = window.open("", "_blank");
      try {
        const d = await mensagem();
        if (janela) { janela.opener = null; janela.location = d.link; } else { location.href = d.link; }
        $("enc-resumo").textContent = "WhatsApp aberto — confira e envie por lá.";
      } catch (e) {
        if (janela) janela.close();
        $("enc-resumo").textContent = "Não consegui montar a mensagem: " + e.message;
      }
    });
    // ENVIAR pelo WhatsApp da empresa (29/10/2026) — só com contato escolhido.
    $("enc-contato").addEventListener("change", conferir);
    $("enc-enviar").addEventListener("click", async () => {
      const sel = $("enc-contato");
      if (!sel.value) { $("enc-resumo").textContent = "Escolha para quem enviar."; return; }
      const vao = itens().filter(i => i.info || i.anexo || i.comprovante).length;
      if (!confirm(`Enviar ${vao} SP(s) para ${sel.options[sel.selectedIndex].text} pelo ` +
                   "WhatsApp da empresa?")) return;
      const botao = $("enc-enviar");
      botao.disabled = true;
      $("enc-resumo").textContent = "Enviando…";
      try {
        const campos = [...document.querySelectorAll("#enc-campos input:checked")].map(c => c.value);
        await postar(barra.dataset.urlEncEnviar, {ids: idsEnc, itens: itens(), campos,
                                                  telefone: sel.value});
        $("enc-resumo").textContent = "✔ Enviado para " + sel.options[sel.selectedIndex].text + ".";
      } catch (e) {
        $("enc-resumo").textContent = e.message;
        botao.disabled = false;
      }
    });
    $("enc-copiar").addEventListener("click", async () => {
      try {
        const d = await mensagem();
        await navigator.clipboard.writeText(d.texto);
        $("enc-resumo").textContent = "Mensagem copiada.";
      } catch (e) { $("enc-resumo").textContent = "Não consegui copiar: " + e.message; }
    });
    $("enc-gravar").addEventListener("click", async () => {
      try {
        const nome = $("enc-nome").value.trim().replace(/\s+/g, " ");
        const d = await postar(barra.dataset.urlEncContatos, {nome, telefone: $("enc-telefone").value});
        const novo = d.contatos.find(c => c.nome === nome);
        pintarContatos(d.contatos, novo ? novo.telefone : undefined);
        conferir();
        $("enc-nome").value = $("enc-telefone").value = "";
        $("enc-contato-msg").textContent = "Guardado — vale para a equipe toda.";
      } catch (e) { $("enc-contato-msg").textContent = e.message; }
    });
    $("enc-apagar").addEventListener("click", async () => {
      const sel = $("enc-contato");
      if (!sel.value) { $("enc-contato-msg").textContent = "Escolha na lista o contato a apagar."; return; }
      if (!confirm("Apagar " + sel.options[sel.selectedIndex].text + " da lista?")) return;
      try {
        const d = await postar(barra.dataset.urlEncContatos, {acao: "remover", telefone: sel.value});
        pintarContatos(d.contatos, "");
        conferir();
        $("enc-contato-msg").textContent = "Apagado.";
      } catch (e) { $("enc-contato-msg").textContent = e.message; }
    });
    btnEnc.addEventListener("click", async () => {
      const ids = idsMarcados();
      if (!ids) return;
      idsEnc = ids;
      $("enc-sub").textContent = `${ids.length} SP(s)`;
      $("enc-corpo").innerHTML = '<p class="cartao-dica">Carregando…</p>';
      $("enc-rodape").hidden = true;
      $("enc-abrir").disabled = $("enc-copiar").disabled = $("enc-enviar").disabled = true;
      $("enc-resumo").textContent = "";
      dlgEnc.showModal();
      try {
        const d = await postar(barra.dataset.urlEncPrevia, {ids});
        const caixa = (s, tipo, tem) => tem
          ? `<input type="checkbox" data-tipo="${tipo}" checked aria-label="${tipo} da SP ${esc(s.id)}">`
          : `<input type="checkbox" data-tipo="${tipo}" disabled title="Esta SP não tem">`;
        $("enc-corpo").innerHTML = `<div class="tabela-rolagem livre enc-lista"><table class="tabela-omie">
          <thead><tr><th>SP</th><th>Credor</th><th class="num">Valor</th><th>Venc.</th><th>Situação</th>
            ${["info:Informações", "anexo:Anexo", "comprovante:Comprovante"].map(x => {
              const [t, r] = x.split(":");
              return `<th class="enc-caixa"><label><input type="checkbox" data-todas="${t}"> ${r}</label></th>`;
            }).join("")}</tr></thead>
          <tbody>${d.sps.map(s => `<tr data-sp="${esc(s.id)}"><td>${esc(s.id)}</td>
            <td class="enc-credor" title="${esc(s.credor)}">${esc(s.credor)}</td>
            <td class="num">${esc(s.valor)}</td><td>${esc(s.vencimento)}</td><td>${esc(s.situacao) || "—"}</td>
            <td class="enc-caixa">${caixa(s, "info", true)}</td>
            <td class="enc-caixa">${caixa(s, "anexo", s.anexos)}</td>
            <td class="enc-caixa">${caixa(s, "comprovante", s.comprovantes)}</td></tr>`).join("")}</tbody>
          </table></div>`;
        $("enc-campos").innerHTML = d.campos.map(c =>
          `<label class="opcao"><input type="checkbox" value="${esc(c.chave)}" checked> ${esc(c.rotulo)}</label>`).join("");
        pintarContatos(d.contatos);
        $("enc-rodape").hidden = false;
        conferir();
      } catch (e) {
        $("enc-corpo").innerHTML = `<div class="aviso erro">Não consegui abrir: ${esc(e.message)}</div>`;
      }
    });
  }

  const btnOmie = document.getElementById("ba-omie");
  const dlgOmie = document.getElementById("dialogo-omie");
  if (btnOmie && dlgOmie) {
    const corpo = document.getElementById("omie-corpo");
    const resumo = document.getElementById("omie-resumo");
    const sub = document.getElementById("omie-sub");
    const marcarPago = document.getElementById("omie-marcar-pago");
    let mudouAlgo = false;
    const esc = t => String(t == null ? "" : t).replace(/[&<>"]/g,
        c => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;"}[c]));
    const ROTULO_FALTA = {status: "status", data: "data do pagamento",
                          comprovante: "comprovante"};
    const marcadasNoModal = () =>
        [...corpo.querySelectorAll("input.omie-sel:checked")].map(c => c.value);
    const conferirBotao = () => {
      if (!marcarPago) return;
      const n = marcadasNoModal().length;
      marcarPago.disabled = !n;
      marcarPago.textContent = n ? `Marcar Pago (${n})` : "Marcar Pago";
    };

    document.getElementById("omie-fechar").addEventListener("click", () => {
      dlgOmie.close();
      if (mudouAlgo) recarregar();
    });

    // As linhas da consulta, por SP. Quando o Omie pede uma pausa, as que
    // faltaram voltam "pendentes": a janela conta o tempo e pede só elas de
    // novo, sozinha (09/10/2026 — "tem que contornar essas mensagens").
    let linhasOmie = {}, ordemOmie = [], rodada = 0;

    const desenhar = () => {
      const linhas = ordemOmie.map(id => linhasOmie[id]);
      const pagas = linhas.filter(l => l.pago).length;
      const antes = new Set(marcadasNoModal());
      const jaDesenhou = !!corpo.querySelector("table.tabela-omie");
      corpo.innerHTML = `<div class="tabela-rolagem livre"><table class="tabela-omie">
        <thead><tr><th></th><th>SP</th><th>Credor</th><th>Valor</th>
          <th>Na planilha</th><th>No Omie</th><th>Falta na planilha</th></tr></thead>
        <tbody>${linhas.map(l => `<tr class="${l.pago ? "omie-pago" : ""}">
          <td>${l.pago && marcarPago ? `<input type="checkbox" class="omie-sel" value="${esc(l.id)}"${(jaDesenhou ? antes.has(l.id) : l.equalizar) || (l.novo && l.equalizar) ? " checked" : ""}>` : ""}</td>
          <td>${esc(l.id)}</td><td>${esc(l.credor)}</td><td class="num">${esc(l.valor)}</td>
          <td>${esc(l.status_planilha) || "—"}</td>
          <td>${l.pendente ? '<span class="cartao-dica">aguardando o Omie…</span>'
               : l.erro ? `<span class="omie-erro">${esc(l.erro)}</span>`
               : `<b>${esc(l.status_omie) || "—"}</b>`}</td>
          <td>${l.pago ? (l.falta.length ? esc(l.falta.map(f => ROTULO_FALTA[f] || f).join(", "))
                                         : "nada — já está igual") : ""}</td>
        </tr>`).join("")}</tbody></table></div>`;
      linhas.forEach(l => { l.novo = false; });
      corpo.querySelectorAll("input.omie-sel").forEach(c => c.addEventListener("change", conferirBotao));
      conferirBotao();
      return pagas;
    };

    async function consultar(ids, minhaRodada) {
      const r = await fetch(barra.dataset.urlOmieConsultar, {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({ids})});
      const d = await r.json();
      if (!d.ok) throw new Error(d.erro || ("HTTP " + r.status));
      if (minhaRodada !== rodada) return;           // a janela foi reaberta
      d.linhas.forEach(l => { l.novo = true; linhasOmie[l.id] = l; });
      const pagas = desenhar();
      const pendentes = ordemOmie.filter(id => linhasOmie[id].pendente);
      if (d.espera && pendentes.length) {
        // O Omie pediu uma pausa: conta o tempo e continua sozinho.
        let falta = d.espera + 2;
        const tique = () => {
          if (minhaRodada !== rodada || !dlgOmie.open) return;
          resumo.textContent = `O Omie pediu uma pausa. Continuo sozinho em ${falta}s `
            + `(faltam ${pendentes.length} SP(s)) — pode deixar a janela aberta.`;
          if (falta-- > 0) { setTimeout(tique, 1000); return; }
          resumo.textContent = `Consultando as ${pendentes.length} que faltavam…`;
          consultar(pendentes, minhaRodada).catch(e => {
            resumo.textContent = "Não consegui continuar: " + e.message;
          });
        };
        tique();
        return;
      }
      resumo.textContent = !pagas ? "Nenhuma das marcadas está paga no Omie."
        : marcarPago ? `${pagas} paga(s) no Omie. Já vêm marcadas as que a planilha não diz por inteiro.`
        : `${pagas} paga(s) no Omie. Para equalizar a planilha, use a consulta na tela Solicitações.`;
    }

    btnOmie.addEventListener("click", async () => {
      const ids = idsMarcados();
      if (!ids) return;
      if (ids.length > 60) { alert("São no máximo 60 SPs por consulta."); return; }
      mudouAlgo = false;
      rodada += 1;
      linhasOmie = {}; ordemOmie = ids.slice();
      sub.textContent = `${ids.length} SP(s)`;
      corpo.innerHTML = '<p class="cartao-dica">Consultando o Omie… uma SP de cada vez, pode levar alguns segundos.</p>';
      resumo.textContent = "";
      if (marcarPago) { marcarPago.disabled = true; marcarPago.hidden = false; }
      dlgOmie.showModal();
      try {
        await consultar(ids, rodada);
      } catch (e) {
        corpo.innerHTML = `<div class="aviso erro">Não consegui consultar: ${esc(e.message)}</div>`;
      }
    });

    if (marcarPago) marcarPago.addEventListener("click", async () => {
      const ids = marcadasNoModal();
      if (!ids.length) return;
      if (!confirm(`Marcar Pago ${ids.length} SP(s)?\n\nGrava na planilha o status, a data do pagamento, o comprovante e a conta lidos do card, e leva para "Pago / Alimentar Omie" os cards que ainda não estão lá.`)) return;
      marcarPago.disabled = true;
      resumo.textContent = "Lendo os cards e gravando…";
      try {
        const r = await fetch(barra.dataset.urlOmiePago, {
          method: "POST", headers: {"Content-Type": "application/json"},
          body: JSON.stringify({ids})});
        const d = await r.json();
        if (!d.ok) throw new Error(d.erro || ("HTTP " + r.status));
        mudouAlgo = true;
        selecaoConsumida();
        const c = d.complemento || {sps: {}};
        corpo.innerHTML = (c.erro ? `<div class="aviso erro">${esc(c.erro)}</div>` : "")
          + `<div class="tabela-rolagem livre"><table class="tabela-omie">
          <thead><tr><th>SP</th><th>Gravado na planilha</th><th>O card não tinha</th><th>Card no Pipefy</th></tr></thead>
          <tbody>${ids.map(id => { const s = c.sps[id] || {gravou: [], faltou: []};
            return `<tr><td>${esc(id)}</td>
              <td>status${s.gravou.length ? ", " + esc(s.gravou.join(", ")) : ""}</td>
              <td>${esc(s.faltou.join(", ")) || "—"}</td>
              <td>${s.erro ? `<span class="omie-erro">${esc(s.erro)}</span>`
                  : s.movido ? "movido para Pago / Alimentar Omie"
                  : `já estava em ${esc(s.fase) || "—"}`}</td></tr>`; }).join("")}
          </tbody></table></div>`;
        resumo.textContent = d.aviso ? "Gravado aqui; o envio à planilha ficou na fila: " + d.aviso
                                     : "Pronto. Feche para ver a lista atualizada.";
        marcarPago.hidden = true;
      } catch (e) {
        resumo.textContent = "Não deu certo: " + e.message;
        marcarPago.disabled = false;
      }
    });
  }

  // --- QR Pix / código de barras das marcadas ------------------------------
  const btnCodigos = document.getElementById("ba-codigos");
  if (btnCodigos) btnCodigos.addEventListener("click", () => {
    const ids = idsMarcados();
    if (!ids) return;
    if (ids.length > 50) { alert("São no máximo 50 SPs por vez."); return; }
    const volta = barra.dataset.origem || "";
    location.href = barra.dataset.urlCodigos + "?"
        + ids.map(i => "id=" + encodeURIComponent(i)).join("&")
        + (volta ? "&origem=" + encodeURIComponent(volta) : "");
  });

  // --- BeeVale das marcadas ------------------------------------------------
  //
  // So habilita quando TODAS as marcadas sao BeeVale, como no Streamlit. Nao e
  // preciosismo: gerar a planilha de recarga de uma SP que se paga por boleto
  // poe dinheiro no cartao de quem nao devia receber, e o card fica marcado
  // como resolvido.
  const btnBeeVale = document.getElementById("ba-beevale");
  if (btnBeeVale) btnBeeVale.addEventListener("click", () => {
    const sel = marcadas();
    if (!sel.length) return;
    const forasteiras = sel.filter(
      c => !(c.dataset.forma || "").toLowerCase().includes("beevale"));
    if (forasteiras.length) {
      alert("O BeeVale so vale para SPs cuja forma de pagamento e BeeVale.\n\n"
            + forasteiras.length + " das marcadas nao sao ("
            + forasteiras.slice(0, 5).map(c => c.value).join(", ")
            + (forasteiras.length > 5 ? "…" : "") + ").");
      return;
    }
    const volta = barra.dataset.origem || "";
    location.href = btnBeeVale.dataset.url + "?"
        + sel.map(c => "id=" + encodeURIComponent(c.value)).join("&")
        + (volta ? "&origem=" + encodeURIComponent(volta) : "");
  });

  // --- Mandar as marcadas para o lote --------------------------------------
  // NAO SAI DA TELA. Antes o botao mandava um formulario e a pessoa era
  // levada para o Lote — perdendo o filtro, a rolagem e a marcacao de quem so
  // queria separar um grupo e continuar conferindo a lista. Pedido do dono em
  // 09/09/2026: "mantenha-se em Solicitacoes, apenas avise que foi executada
  // a acao".
  const btnLote = document.getElementById("ba-enviar-lote");
  if (btnLote) btnLote.addEventListener("click", async () => {
    const ids = idsMarcados();
    if (!ids) return;
    selecaoConsumida();
    btnLote.disabled = true;
    try {
      const r = await fetch(barra.dataset.urlEnviarLote, {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({ids: ids})
      });
      const d = await r.json();
      if (!d.ok) { alert("Não deu certo: " + (d.erro || "erro desconhecido")); return; }
      recado(d.quantas + " SP(s) entraram no grupo \"" + d.titulo + "\" do lote.",
             barra.dataset.urlLote, "Ver o lote");
    } catch (e) { alert("Falhou a comunicação com o servidor: " + e); }
    finally { btnLote.disabled = false; }
  });

  // O aviso de que a acao saiu. Discreto, some sozinho, e leva um link para
  // quem quiser conferir — mas sem arrastar ninguem para outra tela.
  function recado(texto, endereco, rotulo) {
    document.querySelectorAll(".recado-acao").forEach(v => v.remove());
    const caixa = document.createElement("div");
    caixa.className = "recado-acao";
    caixa.textContent = texto + " ";
    if (endereco) {
      const link = document.createElement("a");
      link.href = endereco;
      link.textContent = rotulo || "Ver";
      caixa.appendChild(link);
    }
    document.body.appendChild(caixa);
    setTimeout(() => caixa.classList.add("saindo"), 6000);
    setTimeout(() => caixa.remove(), 6600);
  }

  // --- Validar as marcadas -------------------------------------------------
  //
  // Grava Validacao = "Sim". E a mesma escrita de sempre (banco, fila, log,
  // planilha), so que na coluna AH. O que muda e o significado: validar e o
  // que destrava o agendamento, entao pede senha PROPRIA — se a de Operador
  // servisse, quem agenda seria o mesmo que autoriza a agendar.
  const btnValidar = document.getElementById("ba-validar");
  if (btnValidar) btnValidar.addEventListener("click", async () => {
    const ids = idsMarcados();
    if (!ids) return;
    selecaoConsumida();
    const senha = prompt(`Validar ${ids.length} SP(s) — marca Validação = "Sim" na `
                         + `planilha (o card do Pipefy não é alterado).`
                         + `\n\nSenha de validação:`);
    if (senha === null) return;
    btnValidar.disabled = true;
    try {
      const r = await fetch(barra.dataset.urlValidar, {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({ids: ids, senha: senha})
      });
      const d = await r.json();
      if (!d.ok) { alert("Não deu certo: " + (d.erro || "erro desconhecido")); return; }
      recarregar();
    } catch (e) { alert("Falhou a comunicação com o servidor: " + e); }
    finally { btnValidar.disabled = false; }
  });

  // --- Cancelar SP (26/11/2026): janela com o que vai, depois o card no Pipefy ---
  const btnCancelarSP = document.getElementById("ba-cancelar-sp");
  if (btnCancelarSP) btnCancelarSP.addEventListener("click", () => {
    const ids = idsMarcados();
    if (!ids) return;
    selecaoConsumida();
    window.abrirCancelarSP(ids, btnCancelarSP.dataset);
  });

  // --- Tirar do lote o que esta marcado ------------------------------------
  //
  // Mexe SO na lista do lote: nao altera status, nao vai para a planilha.
  // A confirmacao diz isso, porque "remover" numa tela de pagamentos assusta.
  const btnRemover = document.getElementById("ba-remover-lote");
  if (btnRemover) btnRemover.addEventListener("click", () => {
    const ids = idsMarcados();
    if (!ids) return;
    selecaoConsumida();
    if (!confirm(`Tirar ${ids.length} SP(s) do lote.\n\nIsto mexe só na sua `
                 + `lista — não altera nada na planilha nem no Pipefy. `
                 + `Confirma?`)) return;
    const form = document.getElementById("form-remover-lote");
    form.querySelector("input[name=ids]").value = ids.join(",");
    form.submit();
  });

  // --- Mover as marcadas para um novo lote, no topo (24/10/2026) ------------
  // Usa o mesmo formulário escondido do "Remover do lote", com outra ação.
  const btnMover = document.getElementById("ba-mover-lote");
  if (btnMover) btnMover.addEventListener("click", () => {
    const ids = idsMarcados();
    if (!ids) return;
    selecaoConsumida();
    const form = document.getElementById("form-remover-lote");
    form.querySelector("input[name=acao]").value = "mover_novo_lote";
    form.querySelector("input[name=ids]").value = ids.join(",");
    form.submit();
  });

  // --- Compartilhar o lote com outro usuário (03/12 e 07/12/2026) ------------
  // Sem nada marcado, vai o lote inteiro (com os grupos); com marcadas, só elas.
  const btnEnviarUsuario = document.getElementById("ba-enviar-usuario");
  if (btnEnviarUsuario) btnEnviarUsuario.addEventListener("click", () => {
    const ids = marcadas().map(c => c.value);
    const dlg = document.getElementById("dialogo-enviar-usuario");
    if (!dlg) return;
    dlg.querySelector("input[name=ids]").value = ids.join(",");
    dlg.querySelector("#enviar-usuario-quantas").textContent =
      ids.length ? ids.length + " SP(s) marcada(s)" : "o lote inteiro";
    dlg.showModal();
  });

  // --- Baixar os anexos das marcadas (26/10/2026) ---------------------------
  // O dono: *"selecionar os registros (…) clicar nesse botão e ele vai baixando
  // tudo (…) melhor baixar separado mesmo, sem compilar"*. Uma janela com os
  // anexos de cada SP (dá para baixar um a um) e "Baixar todos", que dispara um
  // arquivo por vez, com um respiro entre eles — o navegador costuma perguntar
  // uma vez se pode baixar vários arquivos; é só permitir.
  const btnAnexos = document.getElementById("ba-anexos");
  if (btnAnexos) btnAnexos.addEventListener("click", () => {
    const esc = t => String(t == null ? "" : t).replace(/[&<>"]/g,
        c => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;"}[c]));
    const itens = marcadas().map(c => {
      let anexos = [];
      try { anexos = JSON.parse(c.dataset.anexos || "[]") || []; } catch (e) { anexos = []; }
      return {sp: c.value, anexos: anexos.filter(u => /^https?:\/\//.test(u))};
    });
    if (!itens.length) { alert("Marque ao menos uma SP."); return; }
    const urls = itens.flatMap(i => i.anexos);
    const semAnexo = itens.filter(i => !i.anexos.length).map(i => i.sp);
    const antiga = document.getElementById("dialogo-anexos");
    if (antiga) antiga.remove();
    const dlg = document.createElement("dialog");
    dlg.className = "dialogo";
    dlg.id = "dialogo-anexos";
    dlg.innerHTML =
      "<h3>Baixar anexos — " + urls.length + " arquivo(s) de " + itens.length + " SP(s)</h3>" +
      (semAnexo.length ? '<p class="cartao-dica">Sem anexo: ' + semAnexo.map(esc).join(", ") + ".</p>" : "") +
      '<div class="tabela-rolagem livre" style="max-height:50vh"><table class="sps"><thead><tr>' +
      "<th>SP</th><th>Anexos</th></tr></thead><tbody>" +
      itens.filter(i => i.anexos.length).map(i => "<tr><td><b>" + esc(i.sp) + "</b></td><td>" +
        i.anexos.map((u, k) => '<a href="' + esc(u) + '" target="_blank" rel="noopener" ' +
          'class="anexo-um">anexo ' + (k + 1) + "</a>").join(" · ") + "</td></tr>").join("") +
      "</tbody></table></div>" +
      '<p class="cartao-dica" id="anexos-recado">"Baixar todos" baixa um arquivo por vez. Se o ' +
      "navegador perguntar se pode baixar vários arquivos, permita. Anexo grande do Google " +
      "Drive pode abrir uma página de confirmação — use o link da linha.</p>" +
      '<div class="lat-acoes" style="margin-top:10px">' +
      (urls.length ? '<button type="button" class="btn" id="anexos-todos">Baixar todos (' +
        urls.length + ")</button>" : "") +
      '<button type="button" class="btn secundario" id="anexos-fechar">Fechar</button></div>';
    document.body.appendChild(dlg);
    dlg.querySelector("#anexos-fechar").addEventListener("click", () => dlg.close());
    const todos = dlg.querySelector("#anexos-todos");
    if (todos) todos.addEventListener("click", () => {
      todos.disabled = true;
      const recado = dlg.querySelector("#anexos-recado");
      urls.forEach((u, k) => setTimeout(() => {
        const quadro = document.createElement("iframe");
        quadro.style.display = "none";
        quadro.src = u;
        document.body.appendChild(quadro);
        setTimeout(() => quadro.remove(), 60000);
        recado.textContent = "Baixando " + (k + 1) + " de " + urls.length + "…" +
          (k + 1 === urls.length ? " pronto. Confira a pasta de downloads." : "");
      }, k * 900));
    });
    dlg.showModal();
  });

  // --- Abrir no Pipefy os cards das marcadas -------------------------------
  //
  // Uma aba por card. O navegador bloqueia isso por padrão quando não parte de
  // um clique — parte, mas o aviso fica de qualquer forma, porque o bloqueio
  // silencioso é o que faz alguém achar que o botão não funciona.
  const btnCards = document.getElementById("ba-cards");
  if (btnCards) btnCards.addEventListener("click", () => {
    const links = marcadas()
        .map(c => c.dataset.card)
        .filter(u => u && u.startsWith("http"));
    if (!links.length) {
      alert("Nenhuma das SPs marcadas tem link de card do Pipefy.");
      return;
    }
    if (links.length > 15 &&
        !confirm(`Isso vai abrir ${links.length} abas. Continua?`)) return;
    let bloqueada = false;
    links.forEach(u => { if (!window.open(u, "_blank", "noopener")) bloqueada = true; });
    if (bloqueada) {
      alert("O navegador bloqueou as abas. Libere as janelas pop-up para este "
            + "site e tente de novo.");
    }
  });

  // --- Copiar os números das marcadas (28/12/2026) --------------------------
  //
  // O dono: *"copiar a lista de SPs que estejam selecionadas numa lista simples
  // separada por vírgula para a área de transferência"*. Na ordem da tela e sem
  // repetir (no Lote a mesma SP pode estar em dois grupos).
  const btnCopiarNumeros = document.getElementById("ba-copiar-numeros");
  if (btnCopiarNumeros) btnCopiarNumeros.addEventListener("click", async () => {
    const numeros = [...new Set(marcadas().map(c => c.value).filter(Boolean))];
    if (!numeros.length) return;
    const texto = numeros.join(", ");
    const rotulo = btnCopiarNumeros.textContent;
    try {
      await navigator.clipboard.writeText(texto);
      btnCopiarNumeros.textContent = `Copiado (${numeros.length})`;
      setTimeout(() => { btnCopiarNumeros.textContent = rotulo; }, 1800);
    } catch (e) {
      // Sem permissão para a área de transferência: mostra para copiar à mão.
      prompt("Copie os números (Ctrl+C):", texto);
    }
  });

  // A ORDEM importa: repor primeiro, e `reporMarcacao` chama `atualizar` só
  // quando repôs alguma coisa. Sem marcação guardada, a tela abre limpa.
  reporMarcacao();
  atualizar();
})();


// ---------------------------------------------------------------------------
// OS BOTÕES DA FICHA — valem para a página inteira e para o modal.
//
// Exposto em window porque o modal carrega a ficha DEPOIS que esta página já
// rodou: quem monta o conteúdo precisa avisar aqui para os botões passarem a
// funcionar. Sem isso, a ficha no modal abriria bonita e inerte.
// ---------------------------------------------------------------------------
window.ligarFicha = function (raiz) {
  // Um clique no campo do codigo seleciona tudo — quem esta pagando copia e
  // cola sem mirar. Vale tambem para a ficha aberta no modal, onde estes
  // campos nascem depois que a pagina ja rodou.
  (raiz || document).querySelectorAll(".copiavel").forEach(campo => {
    if (campo.dataset.ligada) return;
    campo.dataset.ligada = "1";
    campo.addEventListener("focus", () => campo.select());
    campo.addEventListener("click", () => campo.select());
  });

  // "ATUALIZAR DA PLANILHA" (03/11/2026): relê só esta SP na SPsBD. Fica antes
  // da caixa de ações porque vale para quem só consulta — essa caixa não
  // existe para esse perfil, e o retorno logo abaixo pularia este botão.
  // No modal, recarrega SÓ a ficha (a lista por trás continua como estava,
  // com a rolagem e a marcação); na página inteira, a página.
  (raiz || document).querySelectorAll(".ficha-da-planilha").forEach(botao => {
    if (botao.dataset.ligada) return;
    botao.dataset.ligada = "1";
    botao.addEventListener("click", async () => {
      const original = botao.textContent;
      botao.disabled = true;
      botao.textContent = "Lendo a planilha…";
      let d;
      try {
        const r = await fetch(botao.dataset.url, {method: "POST"});
        d = await r.json();
      } catch (e) {
        d = {ok: false, erro: "Falhou a comunicação com o servidor: " + e};
      }
      botao.disabled = false;
      botao.textContent = original;
      if (!d.ok) { alert("Não deu certo: " + (d.erro || "erro desconhecido")); return; }
      const msg = d.mudou && d.mudou.length
          ? "Atualizada da planilha. Mudou: " + d.mudou.join(", ") + "."
          : "Atualizada: a ficha já estava igual à planilha.";
      const noModal = botao.closest("#ficha-modal-corpo");
      if (noModal && window.abrirFicha) {
        await window.abrirFicha(botao.dataset.ficha, botao.dataset.sp);
        const aviso = document.createElement("div");
        aviso.className = "aviso ok ficha-da-planilha-msg";
        aviso.textContent = msg;
        noModal.prepend(aviso);
      } else {
        alert(msg);
        location.reload();
      }
    });
  });

  const caixa = (raiz || document).querySelector(".ficha-acoes");
  if (!caixa || caixa.dataset.ligada) return;
  caixa.dataset.ligada = "1";

  const sp = caixa.dataset.sp;
  const url = caixa.dataset.urlAlterar;

  async function mandar(mudancas, rotulo) {
    for (const [coluna, valor, extra] of mudancas) {
      const r = await fetch(url, {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify(Object.assign({ids: [sp], coluna: coluna, valor: valor,
                                            acao: rotulo}, extra || {}))
      });
      const d = await r.json();
      if (!d.ok) { alert("Não deu certo: " + (d.erro || "erro desconhecido")); return false; }
      const falhou = resumoDoComplemento(d.complemento);
      if (falhou) alert(falhou);
    }
    return true;
  }

  caixa.querySelectorAll("button[data-coluna]").forEach(botao => {
    botao.addEventListener("click", async () => {
      const rotulo = botao.textContent.trim();
      const valor = botao.dataset.valor;
      // Trava da Validacao, como no Streamlit. Antes o botao vinha
      // `disabled`: nao gravava nada, mas tambem nao dizia nada — quem nao
      // leu o aviso logo acima achava que o botao estava quebrado.
      // Chave Pix "Atualizar Chave" (09/10/2026): só diz por quê.
      if (botao.dataset.motivo) { alert(botao.dataset.motivo); return; }
      if (botao.dataset.bloqueado) {
        const validarAgora = caixa.querySelector("#ficha-validar");
        const querValidar = confirm(
          `Não dá para "${rotulo}" nesta SP: a coluna Validação precisa `
          + `estar como "Sim".\n\nQuer validar a SP ${sp} agora?`);
        if (querValidar && validarAgora) validarAgora.click();
        return;
      }
      const efeito = botao.dataset.coluna === "agendado" && valor === "Desagendar"
          ? `Apagar o agendamento da SP ${sp}. Se ela já foi agendada no banco, EXCLUA `
            + `o pagamento lá: o robô do banco é avisado de que ela pode ser agendada de novo`
          : `${rotulo} na SP ${sp}`;
      if (!confirm(efeito + ".\n\nIsto escreve na planilha SPsBD. O Pipefy NÃO "
                   + "é alterado. Confirma?")) return;
      botao.disabled = true;
      try {
        if (await mandar([[botao.dataset.coluna, valor]], rotulo)) location.reload();
      } catch (e) { alert("Falhou a comunicação com o servidor: " + e); }
      finally { botao.disabled = false; }
    });
  });

  const validar = caixa.querySelector("#ficha-validar");
  if (validar) validar.addEventListener("click", async () => {
    const senha = prompt(`Validar a SP ${sp} — marca Validação = "Sim" na planilha `
                         + `(o card do Pipefy não é alterado) e destrava o agendamento.`
                         + `\n\nSenha de validação:`);
    if (senha === null) return;
    validar.disabled = true;
    try {
      const r = await fetch(caixa.dataset.urlValidar, {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({ids: [sp], senha: senha})
      });
      const d = await r.json();
      if (!d.ok) { alert("Não deu certo: " + (d.erro || "erro desconhecido")); return; }
      location.reload();
    } catch (e) { alert("Falhou a comunicação com o servidor: " + e); }
    finally { validar.disabled = false; }
  });

  // O botao de remover risco vive DENTRO do aviso de risco, e nao na caixa de
  // acoes — por isso e procurado no documento (ou no modal), nao na caixa.
  const semRisco = (raiz || document).querySelector("#ficha-sem-risco");
  if (semRisco) semRisco.addEventListener("click", async () => {
    if (!confirm(`Marcar a SP ${sp} como REVISADA — ela sai da lista de risco `
                 + `de duplicidade.\n\nFica registrado que foi você quem `
                 + `revisou. Confirma?`)) return;
    semRisco.disabled = true;
    try {
      const r = await fetch(caixa.dataset.urlSemRisco, {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({ids: [sp]})
      });
      const d = await r.json();
      if (!d.ok) { alert("Não deu certo: " + (d.erro || "erro desconhecido")); return; }
      location.reload();
    } catch (e) { alert("Falhou a comunicação com o servidor: " + e); }
    finally { semRisco.disabled = false; }
  });

  const agBanco = caixa.querySelector("#ficha-agendar-banco");
  if (agBanco) agBanco.addEventListener("click", async () => {
    agBanco.disabled = true;
    try {
      if (await agendarNoBanco(caixa.dataset.urlAgendarBanco, [sp])) location.reload();
    } catch (e) { alert("Falhou a comunicação com o servidor: " + e); }
    finally { agBanco.disabled = false; }
  });

  // "Limpar Pgto": Status Pgt volta para "Pagar", o Agendado fica vazio e — desde
  // 19/12/2026, pedido do dono — o LINK DO COMPROVANTE e a DATA DE PAGAMENTO
  // saem. A conta do pagamento NÃO é tocada (ele não pediu).
  const limpar = caixa.querySelector("#ficha-limpar");
  if (limpar) limpar.addEventListener("click", async () => {
    if (!confirm(`Limpar o pagamento da SP ${sp}: Status Pgt volta para "Pagar", `
                 + `o Agendado fica vazio e saem o link do comprovante e a data de pagamento.`
                 + `\n\nIsto escreve na planilha SPsBD. Confirma?`)) return;
    limpar.disabled = true;
    try {
      const ok = await mandar([["status_pgt", "Pagar", {limpar_comprovante: true}],
                               ["agendado", "Desagendar"]],
                              "Ficha: Limpar Pgto");
      if (ok) location.reload();
    } catch (e) { alert("Falhou a comunicação com o servidor: " + e); }
    finally { limpar.disabled = false; }
  });
};

// A ficha aberta como página inteira liga na hora.
document.addEventListener("DOMContentLoaded", () => window.ligarFicha(document));


// ---------------------------------------------------------------------------
// A BUSCA POR ATUALIZACOES DE 90 EM 90 SEGUNDOS
//
// O Streamlit tinha "Auto-atualizar (90s)", ligado por padrao. A conversao
// deixou de fora, e com isso a base so se atualizava quando alguem apertava o
// botao em Configuracoes — o agendador externo que deveria chamar a
// sincronizacao nao da sinal de ter sido configurado.
//
// Aqui a tela aberta faz duas coisas a cada 90 s: pede ao servidor que
// DISPARE a sincronizacao se ela estiver velha, e pergunta se a base mudou.
//
// E NAO RECARREGA SOZINHA COM SPs MARCADAS. Recarregar por baixo de quem
// acabou de marcar vinte linhas apagaria a selecao — e isso e pior do que ver
// um numero com dois minutos de idade. Nesse caso aparece um aviso discreto e
// quem decide e a pessoa.
// ---------------------------------------------------------------------------
(function () {
  const marca = document.getElementById("frescor");
  if (!marca) return;

  const CADA = 90000;
  const url = marca.dataset.url;
  let carimboInicial = marca.dataset.carimbo || "";
  let avisando = false;

  function temSelecao() {
    return document.querySelectorAll("input.marca:checked").length > 0;
  }

  function temModalAberto() {
    const modal = document.getElementById("ficha-modal");
    return !!(modal && modal.open);
  }

  function avisar() {
    if (avisando) return;
    avisando = true;
    const barra = document.createElement("div");
    barra.className = "aviso-frescor";
    barra.innerHTML =
      '<span>A base foi atualizada desde que você abriu esta tela.</span>' +
      '<button class="btn" type="button">Ver o que mudou</button>';
    barra.querySelector("button").addEventListener(
      "click", () => location.reload());
    document.body.appendChild(barra);
  }

  async function bater() {
    try {
      const r = await fetch(url, {headers: {"Accept": "application/json"}});
      if (!r.ok) return;                 // sessao caiu, rede oscilou: cala
      const d = await r.json();
      if (!d.carimbo) return;
      if (!carimboInicial) { carimboInicial = d.carimbo; return; }
      if (d.carimbo === carimboInicial) return;

      // Mudou. Se ninguem esta no meio de nada, recarrega; senao, avisa.
      if (temSelecao() || temModalAberto()) avisar();
      else location.reload();
    } catch (e) {
      // De fundo: um erro aqui nao pode aparecer na cara de quem so olhava.
    }
  }

  setInterval(bater, CADA);
})();


/* ---------------------------------------------------------------------------
   COMPROVANTES — arrastar e soltar, e a tela se atualizando sozinha.

   O dono pediu em 11/09/2026: "eu arrasto esses comprovantes pra dentro da
   tela e dispara a automacao". E logo depois: "se eu sair da tela e voltar, a
   informacao vai ser me dada ainda?".

   VAI. O resultado NAO mora aqui: mora no banco. Este arquivo so mostra. Se a
   pessoa fechar a aba no meio, o processo separado continua, e ao voltar ela
   ve tudo. Por isso aqui nao se guarda nada em memoria de pagina.
--------------------------------------------------------------------------- */
(function () {
  const area = document.getElementById("area-solta");
  const campo = document.getElementById("campo-comprovantes");
  const lista = document.getElementById("escolhidos");
  const botao = document.getElementById("btn-enviar");
  if (!area || !campo) return;

  function descrever() {
    const arquivos = Array.from(campo.files || []);
    botao.disabled = arquivos.length === 0;
    if (!arquivos.length) { lista.hidden = true; lista.textContent = ""; return; }
    const mb = t => (t / (1024 * 1024)).toFixed(1).replace(".", ",");
    lista.hidden = false;
    lista.textContent = arquivos.length + " arquivo(s): "
        + arquivos.map(a => `${a.name} (${mb(a.size)} MB)`).join(" · ");
  }

  // `dragover` PRECISA do preventDefault, senao o navegador abre o PDF numa
  // aba nova em vez de deixar soltar aqui — e a pessoa perde o que arrastou.
  ["dragenter", "dragover"].forEach(evento => {
    area.addEventListener(evento, e => {
      e.preventDefault();
      area.classList.add("por-cima");
    });
  });
  ["dragleave", "drop"].forEach(evento => {
    area.addEventListener(evento, e => {
      e.preventDefault();
      area.classList.remove("por-cima");
    });
  });

  area.addEventListener("drop", e => {
    receber(Array.from((e.dataTransfer && e.dataTransfer.files) || []));
  });

  // COLAR (Ctrl+V) os PDFs copiados na pasta (30/11/2026, tela do lote): so quando
  // o que se colou sao ARQUIVOS e o cursor nao esta num campo de texto — colar a
  // lista de SPs no lote continua igual.
  document.addEventListener("paste", e => {
    const alvo = e.target;
    if (alvo && (alvo.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(alvo.tagName))) return;
    const colados = Array.from((e.clipboardData && e.clipboardData.files) || []);
    if (!colados.length) return;
    e.preventDefault();
    receber(colados);
  });

  function receber(soltos) {
    const pdfs = soltos.filter(a => /\.pdf$/i.test(a.name));
    if (!pdfs.length) {
      alert("Solte arquivos PDF. Comprovante em foto ou print ainda nao e "
            + "aceito por aqui.");
      return;
    }
    if (pdfs.length < soltos.length) {
      alert((soltos.length - pdfs.length) + " arquivo(s) que nao sao PDF "
            + "ficaram de fora.");
    }
    // DataTransfer e o unico jeito de por arquivos soltos dentro do <input>,
    // que e quem o formulario envia. Sem isto o arrastar nao manda nada.
    const saco = new DataTransfer();
    pdfs.forEach(a => saco.items.add(a));
    campo.files = saco.files;
    descrever();
  }

  campo.addEventListener("change", descrever);

  // O botao so pode ser apertado uma vez: dois envios do mesmo arquivo criariam
  // dois lotes. A baixa duplicada e barrada pelo robo, mas a tela ficaria com
  // duas linhas dizendo a mesma coisa, e isso confunde na hora de conferir.
  const form = document.getElementById("form-comprovantes");
  if (form) form.addEventListener("submit", () => {
    botao.disabled = true;
    botao.textContent = "Mandando…";
  });

  // Enquanto houver lote na fila ou processando, a tela se atualiza sozinha.
  // Quem diz se HA trabalho e o servidor, num atributo — nao o texto da
  // pagina. E perguntar so o andamento (consulta curta) em vez de recarregar
  // tudo: o banco tem um decimo de um nucleo.
  const estado = document.getElementById("comprovantes-estado");
  if (estado && estado.dataset.trabalhando) {
    let tentativas = 0;
    const relogio = setInterval(async () => {
      // Para de perguntar depois de ~10 minutos. Uma tela esquecida aberta a
      // noite inteira nao pode ficar batendo no banco para sempre.
      if (++tentativas > 120) { clearInterval(relogio); return; }
      try {
        const r = await fetch(estado.dataset.urlEstado, {
          headers: {"Accept": "application/json"}});
        const dados = await r.json();
        const parado = !dados.rodando && !(dados.lotes || []).some(
            l => l.situacao === "ESPERANDO" || l.situacao === "RODANDO");
        // Recarrega UMA vez quando tudo terminou, para mostrar as linhas.
        if (parado) { clearInterval(relogio); location.reload(); return; }
        // E a cada LEVA que volta do robo (21/11/2026): as paginas da lista saem de
        // "Aguardando a baixa" para o resultado sem esperar o envio inteiro.
        const marca = (dados.lotes || []).map(l => l.id + ":" + l.situacao + ":" + l.levas_feitas).join("|");
        if (estado.dataset.marca === undefined) estado.dataset.marca = marca;
        else if (marca !== estado.dataset.marca) { clearInterval(relogio); location.reload(); }
      } catch (e) { /* rede caiu: a proxima tentativa resolve */ }
    }, 5000);
  }
})();


/* ---------------------------------------------------------------------------
   DOCUMENTACAO FISCAL — as duas pilhas.

   O que o sistema propoe com confianca ja vem MARCADO pelo servidor; o que tem
   duvida vem desmarcado. Este arquivo NAO decide nada disso — ele so conta o
   que esta marcado e manda. A decisao de marcar ou nao e do servidor, onde a
   regra mora, e nao da tela.

   POR QUE ISSO IMPORTA: propor cria fadiga de aprovacao. Se a tela pudesse
   marcar tudo "para facilitar", em tres semanas ninguem conferiria mais — o
   mesmo olho cansado, so que mais rapido.
--------------------------------------------------------------------------- */
(function () {
  const config = document.getElementById("fiscal-config");
  const botao = document.getElementById("btn-confirmar-fiscal");
  if (!config || !botao) return;

  const marcas = () => Array.from(document.querySelectorAll(".fiscal-marca"));
  const marcadas = () => marcas().filter(c => c.checked);
  const contador = document.getElementById("fiscal-quantas");
  const todas = document.getElementById("fiscal-todas");

  // "Confirmar" so age no que TEM proposta; a IA age em qualquer marcada, e e
  // justamente nas SEM proposta que ela serve. Sao dois conjuntos diferentes
  // sobre as mesmas caixinhas.
  const comProposta = () => marcadas().filter(c => c.dataset.documentacao);
  const botaoIA = document.getElementById("btn-ia-fiscal");

  function atualizar() {
    const quantas = marcadas().length;
    const propostas = comProposta().length;
    botao.disabled = propostas === 0;
    if (botaoIA) botaoIA.disabled = quantas === 0;
    if (contador) {
      contador.textContent = quantas === 0 ? "Nenhuma marcada"
          : quantas + (quantas === 1 ? " marcada" : " marcadas")
            + (propostas < quantas
               ? ` (${propostas} com proposta)` : "");
    }
    if (todas) {
      const total = marcas().length;
      todas.checked = total > 0 && quantas === total;
      todas.indeterminate = quantas > 0 && quantas < total;
    }
  }

  marcas().forEach(c => c.addEventListener("change", atualizar));
  if (todas) todas.addEventListener("change", () => {
    marcas().forEach(c => { c.checked = todas.checked; });
    atualizar();
  });
  atualizar();

  // --- Mandar para a IA ler o anexo -----------------------------------------
  //
  // NUNCA automatico: quem escolhe e o dono, SP a SP. E a confirmacao diz o
  // que custa, porque cada leitura e cobrada — um clique distraido em duzentas
  // linhas seria uma conta que ninguem pediu.
  if (botaoIA) botaoIA.addEventListener("click", async () => {
    const ids = marcadas().map(c => c.dataset.sp);
    const semAnexo = marcadas().filter(c => !c.dataset.anexo).length;
    if (!ids.length) return;
    let recado = `Ler o anexo de ${ids.length} SP(s) com IA.\n\n`
        + `Cada leitura e cobrada. A IA PROPOE — quem confirma continua sendo `
        + `voce.`;
    if (semAnexo) {
      recado += `\n\nATENCAO: ${semAnexo} nao tem anexo e vao ser puladas.`;
    }
    if (!confirm(recado)) return;

    botaoIA.disabled = true;
    const antes = botaoIA.textContent;
    botaoIA.textContent = "Mandando…";
    try {
      const r = await fetch(config.dataset.urlIa, {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({ids}),
      });
      const dados = await r.json();
      if (!dados.ok) { alert(dados.erro || "Nao consegui enfileirar."); return; }
      alert(dados.aviso);
      location.reload();
    } catch (e) {
      alert("Nao consegui falar com o servidor: " + e);
    } finally {
      botaoIA.disabled = false;
      botaoIA.textContent = antes;
    }
  });

  botao.addEventListener("click", async () => {
    const itens = comProposta().map(c => ({
      sp: c.dataset.sp,
      documentacao: c.dataset.documentacao,
      chave: c.dataset.chave || "",
      confianca: parseInt(c.dataset.confianca || "0", 10) || 0,
      motivo: c.dataset.motivo || "",
    }));
    if (!itens.length) return;

    // A CONFIRMACAO DIZ O QUE VAI ACONTECER E O QUE NAO VAI. "Confirmar" numa
    // tela fiscal soa como "ja foi para a contabilidade"; aqui ainda nao foi
    // nem para o card.
    if (!confirm(`Confirmar a analise de ${itens.length} SP(s).\n\n`
                 + `Isto grava a decisao aqui. A gravacao nos cards do Pipefy `
                 + `e o passo seguinte.`)) return;

    botao.disabled = true;
    const texto = botao.textContent;
    botao.textContent = "Gravando…";
    try {
      const r = await fetch(config.dataset.urlConfirmar, {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({itens}),
      });
      const dados = await r.json();
      if (!dados.ok) { alert(dados.erro || "Nao consegui gravar."); return; }
      if ((dados.recusadas || []).length) {
        alert(`${dados.gravadas} gravada(s). Estas ficaram de fora:\n`
              + dados.recusadas.join("\n"));
      }
      location.reload();
    } catch (e) {
      alert("Nao consegui falar com o servidor: " + e);
    } finally {
      botao.disabled = false;
      botao.textContent = texto;
    }
  });
})();


/* ---------------------------------------------------------------------------
   DOCUMENTACAO FISCAL — as acoes que moram DENTRO da tela de trabalho.

   Correcao do dono em 13/09/2026: *"ao buscar na Receita as notas emitidas
   contra a BWS, nao tem absolutamente nada a ver eu estar com um botao desse
   fora da tela de trabalho. (...) Ler, e pra estar dentro da tela. Gravar nos
   cards, e pra estar dentro da tela. Eu estou trabalhando la, estou tratando
   la, e vou operacionalizar por la."*

   Este bloco cuida de tres coisas, e vive SEPARADO do bloco das duas pilhas
   acima porque as duas visoes (por lancamento e por nota) usam partes
   diferentes: a visao por nota nao tem caixinhas nem botao de confirmar, e o
   bloco de cima desiste logo no comeco quando nao encontra o botao dele.

     1. disparar as tarefas longas e acompanhar o andamento;
     2. escrever a documentacao A MAO, quando o sistema nao propos nada;
     3. associar uma nota orfa a uma SP, do lado da nota.
--------------------------------------------------------------------------- */
(function () {
  const config = document.getElementById("fiscal-config");
  if (!config || !config.dataset.urlTarefa) return;

  // --- 1. As tarefas longas ------------------------------------------------
  //
  // O andamento vem do BANCO, nao da memoria de um processo: continua certo
  // mesmo se o servico reiniciar no meio, e mesmo se a tela for aberta de
  // outro aparelho. E o mesmo arranjo da tela de Configuracoes.
  const painelAndamento = document.getElementById("andamento-fiscal");
  let relogio = null;

  /* ⚠️ COMO A TELA SABE QUE ACABOU — reescrito em 16/09/2026.

     Reclamacao do dono: *"quando clicamos em buscar nao vemos em canto nenhum
     se a busca esta de fato acontecendo, apenas uma mensagem dizendo que esta
     sendo buscado. E ruim isso, ainda mais que nao ta funcionando ainda de
     fato."*

     A CAUSA: a tela so recarregava depois de ter VISTO a tarefa rodando, e
     perguntava de quatro em quatro segundos. Uma rodada curta — e a busca
     estava falhando rapido — comeca e termina entre duas perguntas. A tela
     nunca via nada, nunca recarregava, e ficava para sempre com "Disparado" na
     cara dele, mostrando o resultado da rodada ANTERIOR. Ou seja: a tela dizia
     "disparei" e depois nao dizia mais nada, para sempre.

     Agora ha DOIS jeitos de saber que acabou, e basta um deles:
       1. a tarefa foi vista rodando e depois nao esta mais;
       2. o carimbo da ultima tarefa concluida MUDOU desde o clique.

     O segundo cobre a rodada curta, que era o caso. E a pergunta passa a ser
     de segundo em segundo nos primeiros 15 segundos — depois disso, de quatro
     em quatro, porque ai ja e tarefa longa e nao ha pressa. */
  function acompanhar(fimAntes) {
    if (!painelAndamento || !config.dataset.urlAndamento) return;
    if (relogio) clearInterval(relogio);
    let viuRodando = false;
    let voltas = 0;

    function terminou() {
      if (relogio) { clearInterval(relogio); relogio = null; }
      painelAndamento.innerHTML =
          '<div class="aviso"><b>Terminou.</b> Atualizando a tela…</div>';
      location.reload();
    }

    async function perguntar() {
      voltas += 1;
      try {
        const r = await fetch(config.dataset.urlAndamento);
        const d = await r.json();
        if (d.rodando) {
          viuRodando = true;
          painelAndamento.innerHTML =
              '<div class="aviso"><b>Rodando agora:</b> '
              + (d.etapa || "") + (d.progresso ? " — " + d.progresso : "")
              + (d.visto_em ? ' <small>(sinal de vida: ' + d.visto_em
                              + ')</small>' : "")
              + '<br><small>Pode continuar trabalhando: isto roda no servidor.'
              + '</small></div>';
          return;
        }
        // Acabou de um dos dois jeitos.
        if (viuRodando || (fimAntes !== undefined && d.ultimo_fim
                           && d.ultimo_fim !== fimAntes)) {
          terminou();
          return;
        }
        // Ainda nao apareceu: entre o clique e a tarefa nascer passa um
        // instante. Depois de um minuto sem sinal nenhum, para de perguntar e
        // DIZ ISSO — ficar girando para sempre e o que ele reclamou.
        if (voltas > 40) {
          if (relogio) { clearInterval(relogio); relogio = null; }
          painelAndamento.innerHTML =
              '<div class="aviso atencao"><b>Disparei, mas nao vi a tarefa '
              + 'comecar.</b><br><small>Pode ser que ela ja tenha terminado, ou '
              + 'que o servidor esteja ocupado. Recarregue a tela para ver o '
              + 'resultado; se nao mudar nada, me avise.</small></div>';
        }
      } catch (e) { /* rede oscilou; a proxima volta tenta de novo */ }
    }

    perguntar();
    relogio = setInterval(() => {
      // Rapido no comeco (rodada curta), calmo depois (rodada longa).
      if (voltas === 15) {
        clearInterval(relogio);
        relogio = setInterval(perguntar, 4000);
      }
      perguntar();
    }, 1000);
  }

  document.querySelectorAll(".fiscal-acoes-tarefa button[data-modo]")
      .forEach(b => b.addEventListener("click", async () => {
    const rotulo = b.textContent.trim();
    if (!confirm(`${rotulo}?\n\nIsto roda no servidor e pode demorar. `
                 + `Voce pode continuar trabalhando.`)) return;
    b.disabled = true;
    const antes = b.textContent;
    b.textContent = "Disparando…";
    // Qual era o carimbo da ultima tarefa concluida ANTES de disparar.
    let fimAntesDoClique;
    try {
      const r0 = await fetch(config.dataset.urlAndamento);
      fimAntesDoClique = (await r0.json()).ultimo_fim;
    } catch (e) { /* sem isto ainda funciona pelo caminho 1 */ }
    try {
      const r = await fetch(config.dataset.urlTarefa, {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({modo: b.dataset.modo}),
      });
      const d = await r.json();
      if (!d.ok) { alert(d.erro || "Nao consegui disparar."); return; }
      if (painelAndamento) {
        painelAndamento.innerHTML =
            '<div class="aviso"><b>Disparado:</b> ' + rotulo
            + '<br><small>Pode continuar trabalhando: isto roda no servidor.'
            + '</small></div>';
      }
      // O carimbo de ANTES vai junto: e comparando com ele que a tela percebe
      // uma rodada curta, que comeca e termina entre duas perguntas.
      acompanhar(fimAntesDoClique);
    } catch (e) {
      alert("Nao consegui falar com o servidor: " + e);
    } finally {
      b.disabled = false;
      b.textContent = antes;
    }
  }));

  // Ja havia carga rodando quando a tela abriu: acompanha sem esperar clique.
  if (painelAndamento && painelAndamento.querySelector(".aviso")) acompanhar();

  // --- 2. Escrever a documentacao A MAO ------------------------------------
  //
  // O buraco que ele achou usando a tela: *"tudo aquilo que voce sugeriu (...)
  // mas o que voce nao sugeriu, como e que eu adiciono a informacao? Porque a
  // planilha ela me permite adicionar, e a tela nao permite."*
  //
  // UMA janela so, preenchida pela linha em que se clicou. Duzentas janelas
  // escondidas na pagina custariam memoria de navegador a toa.
  const dlg = document.getElementById("dlg-mao");
  const campoDoc = document.getElementById("mao-documentacao");
  const campoChave = document.getElementById("mao-chave");
  const alvoQuem = document.getElementById("mao-quem");
  const alvoNota = document.getElementById("mao-nota");
  const alvoErro = document.getElementById("mao-erro");
  let spAtual = "";

  function recado(texto, classe) {
    if (!alvoErro) return;
    alvoErro.innerHTML = texto
        ? '<div class="aviso ' + (classe || "atencao") + '">' + texto + '</div>'
        : "";
  }

  if (dlg) {
    document.querySelectorAll(".fiscal-mao").forEach(b =>
      b.addEventListener("click", () => {
        spAtual = b.dataset.sp;
        if (alvoQuem) {
          alvoQuem.textContent = `SP ${b.dataset.sp} · ${b.dataset.credor}`
              + ` · ${b.dataset.valor}`;
        }
        if (campoDoc) campoDoc.value = b.dataset.documentacao || "";
        if (campoChave) campoChave.value = b.dataset.chave || "";
        if (alvoNota) alvoNota.textContent = "";
        recado("");
        dlg.showModal();
        conferirChave();
      }));

    // CONFERIR A CHAVE ENQUANTO SE DIGITA. Uma chave errada nao da erro: ela
    // grava no card uma nota que nao e a da despesa, e ninguem descobre — e e
    // exatamente esse o defeito que esta tela existe para achar. Dizer de quem
    // e a nota ANTES de gravar e o que transforma digitacao em conferencia.
    let esperaChave = null;
    async function conferirChave() {
      if (!campoChave || !alvoNota || !config.dataset.urlNota) return;
      const digitos = (campoChave.value || "").replace(/\D/g, "");
      if (digitos.length !== 44) {
        alvoNota.textContent = digitos.length
            ? `${digitos.length} de 44 numeros` : "";
        return;
      }
      try {
        const r = await fetch(config.dataset.urlNota + "?chave="
                              + encodeURIComponent(digitos));
        const d = await r.json();
        if (d.nota) {
          alvoNota.textContent = `Nota ${d.nota.numero} — ${d.nota.emitente}`
              + (d.nota.status ? ` (${d.nota.status})` : "");
        } else {
          // NAO E ERRO: a nota pode ainda nao ter sido importada. Dizer que
          // ela "nao existe" faria a pessoa desistir de uma chave correta.
          alvoNota.textContent = "Esta chave ainda nao esta na lista de notas "
              + "daqui — pode ser nota que ainda nao foi importada.";
        }
      } catch (e) { alvoNota.textContent = ""; }
    }
    if (campoChave) campoChave.addEventListener("input", () => {
      if (esperaChave) clearTimeout(esperaChave);
      esperaChave = setTimeout(conferirChave, 400);
    });

    const btnCancelar = document.getElementById("btn-mao-cancelar");
    if (btnCancelar) btnCancelar.addEventListener("click", e => {
      e.preventDefault();
      dlg.close();
    });

    const btnGravar = document.getElementById("btn-mao-gravar");
    if (btnGravar) btnGravar.addEventListener("click", async e => {
      e.preventDefault();
      btnGravar.disabled = true;
      const antes = btnGravar.textContent;
      btnGravar.textContent = "Gravando…";
      try {
        const r = await fetch(config.dataset.urlMao, {
          method: "POST", headers: {"Content-Type": "application/json"},
          body: JSON.stringify({
            sp: spAtual,
            documentacao: campoDoc ? campoDoc.value : "",
            chave: campoChave ? campoChave.value : "",
          }),
        });
        const d = await r.json();
        if (!d.ok) { recado(d.erro || "Nao consegui gravar."); return; }
        dlg.close();
        location.reload();
      } catch (e2) {
        recado("Nao consegui falar com o servidor: " + e2);
      } finally {
        btnGravar.disabled = false;
        btnGravar.textContent = antes;
      }
    });
  }

  // --- 3. Associar uma nota orfa a uma SP ----------------------------------
  //
  // Do lado da NOTA. Passa pelo mesmo caminho da decisao a mao, entao a nota
  // associada some desta lista sozinha na proxima leitura — a lista de orfas e
  // "nota sem chave gravada em SP nenhuma".
  /* =====================================================================
     UM CLIQUE POR NOTA, SEM A PAGINA IR EMBORA — 13/09/2026

     Reclamacao do dono, usando a tela: *"eu clico 'usar este'. Enquanto ele
     esta pensando eu ja vou pra outro e clico em 'usar este'. So que parece
     que so aceita o primeiro. A pagina vai la pra cima. Eu poderia ser rapido
     se eu pudesse ir seguindo, clicar no outro, e nao ficar esse vai-e-volta
     de pagina."*

     A CAUSA ERA O `location.reload()`: recarregar mata as gravacoes que ainda
     estao no ar (por isso "so aceita o primeiro") e joga a rolagem para o
     topo de uma pagina de 200 linhas. Agora cada linha se resolve sozinha, no
     lugar onde esta, e varias podem estar gravando ao mesmo tempo.

     A PERGUNTA DE CONFIRMACAO E UMA SO, na primeira da sessao: ela existe
     para explicar a regra (a categoria sai da chave, as parcelas irmas vao
     junto), e repetir a explicacao a cada clique e exatamente o atrito que ele
     esta pedindo para tirar. Depois da primeira, o clique dispara.
  ===================================================================== */
  let jaExplicou = false;

  function marcarAssociada(botao, d) {
    const caixa = botao.closest(".nota-candidata") || botao.parentNode;
    const irmas = d.parcelas_irmas || [];
    const linha = document.createElement("div");
    linha.className = "associada-agora";
    linha.textContent = "✔ associada à SP " + d.sp_id
      + (d.documentacao ? " · " + d.documentacao : "")
      + (irmas.length
         ? " · e mais " + irmas.length + " parcela(s) da mesma nota: "
           + irmas.join(", ")
         : "");
    /* A LINHA INTEIRA DA NOTA sai do caminho: associada, ela deixou de ser
       orfa, e deixar as outras candidatas clicaveis convidaria a gravar uma
       segunda nota na mesma SP. */
    const tr = botao.closest("tr");
    if (tr) {
      tr.classList.add("nota-resolvida");
      tr.querySelectorAll(".fiscal-associar").forEach(o => {
        o.disabled = true;
        o.textContent = "—";
      });
    }
    caixa.appendChild(linha);
  }

  document.querySelectorAll(".fiscal-associar").forEach(b =>
    b.addEventListener("click", async () => {
      if (!jaExplicou) {
        if (!confirm(`Associar esta nota a SP ${b.dataset.sp}`
                     + ` (${b.dataset.credor})?\n\n`
                     + `A categoria sai de dentro da propria chave. A gravacao `
                     + `no card do Pipefy e o passo seguinte.\n\n`
                     + `Se a SP for parcela de um parcelamento, as demais `
                     + `parcelas da MESMA nota (mesmo CNPJ e mesmo n° de nota `
                     + `no card, ainda sem nota apontada) recebem a mesma `
                     + `associacao.\n\n`
                     + `Esta pergunta e so desta vez: daqui em diante o clique `
                     + `grava direto, e cada linha mostra o resultado no lugar `
                     + `onde esta.`)) return;
        jaExplicou = true;
      }
      b.disabled = true;
      const antes = b.textContent;
      b.textContent = "gravando…";
      try {
        const r = await fetch(config.dataset.urlMao, {
          method: "POST", headers: {"Content-Type": "application/json"},
          body: JSON.stringify({sp: b.dataset.sp, chave: b.dataset.chave}),
        });
        const d = await r.json();
        if (!d.ok) {
          b.textContent = antes;
          b.disabled = false;
          /* O RECADO VAI NA LINHA, e nao num alerta: alerta bloqueia, e ele
             esta clicando em varias ao mesmo tempo. */
          const erro = document.createElement("div");
          erro.className = "associada-erro";
          erro.textContent = "✕ " + (d.erro || "Nao consegui associar.");
          (b.closest(".nota-candidata") || b.parentNode).appendChild(erro);
          return;
        }
        b.textContent = "associada";
        marcarAssociada(b, d);
      } catch (e) {
        b.textContent = antes;
        b.disabled = false;
        const erro = document.createElement("div");
        erro.className = "associada-erro";
        erro.textContent = "✕ nao consegui falar com o servidor: " + e;
        (b.closest(".nota-candidata") || b.parentNode).appendChild(erro);
      }
    }));
})();


/* ---------------------------------------------------------------------------
   A NAVEGACAO QUE CABE — 13/09/2026

   Reclamacao do dono: *"numa tela grande e tranquilo de navegar, porque todos
   aparecem, mas numa tela pequena ele fica escondido, as ultimas."*

   NAO HA LARGURA DE CORTE CHUTADA. A pagina MEDE: se a faixa de abas nao couber
   inteira, ela sai e entra o botao de menu, que lista todas as telas. Escolher
   um numero magico (900px? 1100px?) erraria sozinho, porque o canto direito do
   topo muda de tamanho conforme a tela — a hora da base e o botao "Atualizar"
   so aparecem em algumas. Medindo, acerta sempre.

   SEM ESTE SCRIPT nada quebra: a faixa fica como era, rolando de lado.
--------------------------------------------------------------------------- */
(function () {
  const topo = document.querySelector(".topo");
  const abas = document.getElementById("topo-abas");
  const botao = document.getElementById("btn-menu");
  const painel = document.getElementById("menu-painel");
  if (!topo || !abas || !botao || !painel) return;

  const ondeEstou = document.getElementById("btn-menu-onde");
  const ativa = abas.querySelector(".topo-aba.ativa");

  // O botao diz ONDE se esta, nao so "Menu". Numa tela pequena a faixa some, e
  // com ela some a unica marca de qual tela esta aberta.
  if (ondeEstou && ativa) ondeEstou.textContent = ativa.textContent.trim();

  function cabe() {
    // Medido com a faixa VISIVEL. Se ela estiver escondida (estado compacto),
    // e preciso mostra-la por um instante para saber se ja caberia de novo —
    // senao a tela nunca voltaria ao normal ao ser alargada.
    const compacto = topo.classList.contains("compacto");
    if (compacto) topo.classList.remove("compacto");
    const serve = abas.scrollWidth <= abas.clientWidth + 1;
    if (compacto && !serve) topo.classList.add("compacto");
    return serve;
  }

  function ajustar() {
    if (cabe()) {
      topo.classList.remove("compacto");
      fechar();
    } else {
      topo.classList.add("compacto");
      botao.hidden = false;
    }
  }

  function abrir() {
    painel.hidden = false;
    botao.setAttribute("aria-expanded", "true");
  }

  function fechar() {
    painel.hidden = true;
    botao.setAttribute("aria-expanded", "false");
  }

  botao.addEventListener("click", e => {
    e.stopPropagation();
    if (painel.hidden) abrir(); else fechar();
  });

  // Clicar fora fecha, e a tecla Esc tambem. Menu aberto que so fecha no
  // proprio botao e menu que fica aberto por engano.
  document.addEventListener("click", e => {
    if (!painel.hidden && !painel.contains(e.target)) fechar();
  });
  document.addEventListener("keydown", e => {
    if (e.key === "Escape") fechar();
  });

  // Redimensionar dispara muito; esperar um instante evita medir dezenas de
  // vezes durante o arrasto da janela.
  let espera = null;
  window.addEventListener("resize", () => {
    if (espera) clearTimeout(espera);
    espera = setTimeout(ajustar, 120);
  });

  ajustar();
})();


/* ---------------------------------------------------------------------------
   RECONFERIR — "como e que eu sei que isso esta sendo analisado?"

   Pergunta do dono em 13/09/2026, e ela tinha razao de ser: a conferencia SEMPRE
   rodou a cada abertura da tela, inclusive sobre o que ja foi decidido e ja foi
   gravado no card — e a tela nunca disse isso em lugar nenhum. O que nao e dito
   nao existe para quem usa.

   O que faltava de verdade era mandar reconferir REGISTROS ESCOLHIDOS, sem
   esperar a proxima abertura. E o que este bloco faz.

   NAO GRAVA NADA e nao custa IA: e so perguntar de novo. Por isso nao pede
   confirmacao — o custo de um clique errado aqui e zero.
--------------------------------------------------------------------------- */
(function () {
  const config = document.getElementById("fiscal-config");
  if (!config || !config.dataset.urlReconferir) return;
  const alvo = document.getElementById("fiscal-reconferencia");

  function linha(i) {
    const mudou = i.mudou
        ? '<b>mudou:</b> estava "' + i.antes + '", proponho "' + i.proposta + '"'
        : '<b>sem mudanca:</b> continua "' + i.antes + '"';
    const nota = i.nota && i.nota.numero
        ? ' · nota ' + i.nota.numero + ' de ' + (i.nota.emitente || "")
          + (i.nota.status ? " (" + i.nota.status + ")" : "")
        : "";
    return '<div class="reconf-item"><b>SP ' + i.sp + '</b> — ' + i.rotulo
         + '<br>' + mudou + nota
         + '<br><small>' + (i.motivo || "") + '</small></div>';
  }

  async function reconferir(ids, botao) {
    if (!ids.length || !alvo) return;
    const antes = botao ? botao.textContent : "";
    if (botao) { botao.disabled = true; botao.textContent = "Conferindo…"; }
    alvo.innerHTML = '<div class="aviso">Reconferindo ' + ids.length
                   + ' lancamento(s)…</div>';
    try {
      const r = await fetch(config.dataset.urlReconferir, {
        method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify({ids}),
      });
      const d = await r.json();
      if (!d.ok) {
        alvo.innerHTML = '<div class="aviso atencao">' + (d.erro || "Falhou.")
                       + '</div>';
        return;
      }
      // A CONCLUSAO VEM PRIMEIRO. Trinta paragrafos sem uma frase no alto
      // seriam trinta paragrafos que ninguem le.
      const cabeca = '<div class="aviso ' + (d.mudaram ? "atencao" : "ok") + '">'
          + '<b>Reconferidos ' + d.itens.length + '</b> agora, contra as notas '
          + 'que existem hoje. ' + d.mudaram + ' com proposta diferente do que '
          + 'esta gravado; ' + d.apontados + ' com alguma coisa a apontar.'
          + (d.faltaram && d.faltaram.length
             ? '<br><small>Nao achei na base: ' + d.faltaram.join(", ")
               + '</small>' : "")
          + '<br><small>Nada foi gravado — isto e so a conferencia.</small>'
          + '</div>';
      alvo.innerHTML = cabeca + d.itens.map(linha).join("");
      alvo.scrollIntoView({behavior: "smooth", block: "nearest"});
    } catch (e) {
      alvo.innerHTML = '<div class="aviso atencao">Nao consegui falar com o '
                     + 'servidor: ' + e + '</div>';
    } finally {
      if (botao) { botao.disabled = false; botao.textContent = antes; }
    }
  }

  const botaoLote = document.getElementById("btn-reconferir");
  if (botaoLote) {
    const marcadas = () => Array.from(
        document.querySelectorAll(".fiscal-marca:checked"));
    // O botao acompanha a selecao, como os outros dois ao lado dele.
    const seguir = () => { botaoLote.disabled = marcadas().length === 0; };
    document.querySelectorAll(".fiscal-marca").forEach(
        c => c.addEventListener("change", seguir));
    const todas = document.getElementById("fiscal-todas");
    if (todas) todas.addEventListener("change", () => setTimeout(seguir, 0));
    seguir();
    botaoLote.addEventListener("click", () =>
        reconferir(marcadas().map(c => c.dataset.sp), botaoLote));
  }

  document.querySelectorAll(".fiscal-reconferir").forEach(b =>
    b.addEventListener("click", () => reconferir([b.dataset.sp], b)));
})();


/* ---------------------------------------------------------------------------
   VER OS DADOS — a prova por tras da proposta.

   Cobranca do dono em 13/09/2026: *"voce sugere e eu quero ver de forma
   completa os dados do que voce esta sugerindo. Os dados do relatorio FSist.
   Como faco? Ou quero ver os dados do registro, nao da pra ver pra validar.
   Isso pra eu ter que confiar somente no que voce observou."*

   A tela mostrava a CONCLUSAO e escondia o que a sustenta. Numa tela cujo
   trabalho e achar erro, quem confere sem poder ver vira carimbo — e carimbo
   nao acha nada.

   O QUE APARECE: a SP inteira, a nota inteira, e a conta dos pontos regra a
   regra — INCLUSIVE as que nao pontuaram, que sao as que explicam por que a
   confianca nao foi maior. E todas as candidatas, nao so a vencedora: ver a
   segunda colocada e o que permite discordar da escolha.
--------------------------------------------------------------------------- */
(function () {
  const config = document.getElementById("fiscal-config");
  const dlg = document.getElementById("dlg-provas");
  if (!config || !dlg || !config.dataset.urlComparar) return;
  const corpo = document.getElementById("provas-corpo");
  const titulo = document.getElementById("provas-sp");

  const esc = s => String(s === null || s === undefined ? "" : s)
      .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");

  const dinheiro = v => (v === null || v === undefined || v === "")
      ? "—"
      : Number(v).toLocaleString("pt-BR",
          {minimumFractionDigits: 2, maximumFractionDigits: 2});

  function ficha(titulo, campos) {
    /* `c.html` chega do servidor JA ESCAPADO e ja com os enderecos virados em
       link (o `com_links` do `formatos.py`, o mesmo da ficha da SP). Quando
       ele nao vem — os campos da nota, que nao tem endereco —, escapa aqui. */
    return '<div class="prova-ficha"><h4>' + esc(titulo) + '</h4><dl>'
      + campos.map(c => '<dt>' + esc(c.rotulo) + '</dt><dd>'
                        + (c.html || esc(c.valor) || "—") + '</dd>').join("")
      + '</dl></div>';
  }

  // A CONTA ABERTA. Cada regra com o que tem de um lado e do outro, quanto
  // vale, e se entrou ou nao. E a parte que responde "por que 35%?".
  function conta(regras) {
    const linha = r => {
      const marca = r.bateu ? "✔" : (r.quase ? "≈" : "✕");
      const classe = r.bateu ? "bateu" : (r.quase ? "quase" : "falhou");
      let lado;
      if (r.chave === "valor") {
        lado = "SP " + dinheiro(r.no_lancamento) + " · nota "
             + dinheiro(r.na_nota)
             + (r.diferenca ? " · diferenca " + dinheiro(r.diferenca) : "")
             /* A CONTA DA PARCELA POR EXTENSO. Sem ela a linha dizia
                "SP 696,34 · nota 2.089,02" e parecia erro. */
             + (r.parcelado ? " · " + esc(r.parcelado) : "");
      } else {
        lado = "SP: " + (esc(r.no_lancamento) || "—")
             + " · nota: " + (esc(r.na_nota) || "—");
      }
      const ganhou = r.bateu ? "+" + r.pontos
                   : (r.quase ? "parcial" : "0 de " + r.pontos);
      return '<tr class="' + classe + '"><td>' + marca + '</td><td>'
           + esc(r.rotulo) + '<br><small>' + lado + '</small></td>'
           + '<td class="num">' + ganhou + '</td></tr>';
    };
    return '<table class="prova-conta"><tbody>'
         + regras.map(linha).join("") + '</tbody></table>';
  }

  /* QUANTAS SPs O BOTAO VAI ALCANCAR — fica no rotulo, que e onde se olha
     antes de clicar. Preenchido por `desenhar` a cada abertura. */
  let quantasSPs = 1;

  function rotuloDoBotao() {
    return quantasSPs > 1
      ? "Usar esta nota nas " + quantasSPs + " SPs do parcelamento"
      : "Usar esta nota nesta SP";
  }

  function candidata(c, i, corte) {
    const cabeca = '<div class="prova-cab"><b>'
        + (i === 0 ? "Melhor candidata" : "Candidata " + (i + 1)) + '</b>'
        + ' — confianca <b>' + c.pontos + '%</b>'
        + (c.pontos >= corte ? ' <span class="etiqueta boa">acima do corte</span>'
                             : ' <span class="etiqueta">abaixo do corte de '
                               + corte + '%</span>')
        + (c.categoria_pela_chave
           ? ' · a chave diz que e <b>' + esc(c.categoria_pela_chave) + '</b>'
           : "")
        + '</div>';
    return '<div class="prova-candidata">' + cabeca
         + '<div class="prova-lados">' + ficha("A nota (como está guardada)", c.campos)
         + '<div class="prova-ficha"><h4>Como os pontos foram contados</h4>'
         + conta(c.regras) + '</div></div>'
         // USAR ESTA NOTA: fecha o par com a candidata que a PESSOA escolheu,
         // e nao so com a que o sistema pos em primeiro. E o que transforma
         // "discordo" em trabalho feito, em vez de reclamacao.
         + (config.dataset.urlMao
            ? '<button class="btn secundario prova-usar" data-chave="'
              + esc(c.chave) + '">' + rotuloDoBotao() + "</button>" : "")
         + '</div>';
  }

  function desenhar(d) {
    if (!d.ok) {
      corpo.innerHTML = '<div class="aviso atencao">'
                      + esc(d.erro || "Não consegui carregar.") + '</div>';
      return;
    }
    const v = d.veredito || {};
    const j = d.diario || {};
    let html = '<div class="aviso ' + (v.propoe ? "info" : "") + '">'
        + '<b>' + esc(v.rotulo || "") + '</b> — ' + esc(v.motivo || "")
        + (v.proposta ? '<br>Proposta: <b>' + esc(v.proposta) + '</b> · '
                      + 'confianca ' + v.confianca + '%' : "")
        + '<br><small>Olhei <b>' + d.olhadas + '</b> nota(s) deste credor. '
        + 'O sistema so propoe a partir de ' + d.corte + '% de confianca.</small>'
        + '</div>';

    if (j.documentacao || j.chave) {
      /* ⚠️ O QUE A IA DISSE, POR EXTENSO. *"Mandei pra IA e entao, o que
         acontece? O que foi que a IA disse? O que foi sugerido? Ficou gravada
         essa informacao onde?"*

         Ficou gravada desde sempre — no diario, com o MOTIVO escrito pela IA.
         Esta janela mostrava a categoria e a chave e engolia justamente o
         texto que responde "o que ela disse". */
      const deQuem = {
        IA: "a IA leu o anexo",
        PESSOA: "uma pessoa informou aqui",
        CONCILIACAO: "o sistema conciliou",
        PIPEFY: "ja veio do card do Pipefy",
      }[j.origem] || j.origem;
      html += '<div class="prova-diario">O que ja esta gravado: <b>'
           + (esc(j.documentacao) || "sem categoria") + '</b>'
           + (j.chave ? ' · chave ' + esc(j.chave) : "")
           + (deQuem ? ' · ' + esc(deQuem) : "")
           + (j.confianca ? " · confianca " + j.confianca + "%" : "")
           + (j.por ? ' · por ' + esc(j.por) : "")
           + (j.motivo
              ? '<div class="prova-motivo">' + esc(j.motivo) + "</div>" : "")
           + '</div>';
    }

    /* =====================================================================
       O PARCELAMENTO, DITO ANTES DO CLIQUE.

       *"Claramente e a situacao de parcelas que informei. Nao deveria haver
       uma associacao com as outras parcelas pra vincular logo tudo? Ou avisar
       que ja ta associado com outras?"*

       Gravar nas irmas ja acontecia — so que ele so descobria DEPOIS de
       clicar. Acao que alcanca mais do que se ve tem de ser anunciada antes.
    ===================================================================== */
    const par = d.parcelas || {};
    quantasSPs = 1 + (par.livres || 0);
    if (par.de) {
      let texto = "<b>Esta SP e a parcela " + par.qual + "/" + par.de
                + " de um pagamento.</b> ";
      if (par.sem_numero) {
        texto += "O card esta SEM o n° da nota, e sem ele nao da para achar as "
               + "outras parcelas com seguranca — esta associacao vale so para "
               + "esta SP.";
      } else if (!(par.irmas || []).length) {
        texto += "Nao encontrei outra SP com o mesmo CNPJ e o mesmo n° de nota. "
               + "Esta associacao vale so para esta SP.";
      } else {
        const partes = [];
        if (par.livres) {
          partes.push("<b>" + par.livres + "</b> ainda sem nota — "
                      + "<b>vao receber esta mesma nota</b> quando voce gravar");
        }
        if (par.mesma_nota) {
          partes.push("<b>" + par.mesma_nota + "</b> ja esta(o) com ESTA nota");
        }
        if (par.outra_nota) {
          partes.push("<b>" + par.outra_nota + "</b> aponta(m) para OUTRA nota "
                      + "— nao sera(ao) mexida(s)");
        }
        texto += "Achei outras " + par.irmas.length + ": " + partes.join("; ")
               + ".";
        texto += '<div class="prova-parcelas">'
          + par.irmas.map(i => {
            const comoEsta = i.situacao === "livre" ? "sem nota"
                           : (i.situacao === "mesma_nota" ? "ja com esta nota"
                              : "com OUTRA nota");
            return '<span class="parcela-irma ' + i.situacao + '">SP '
                 + esc(i.id) + " · parcela " + esc(i.parcela) + " · "
                 + dinheiro(i.valor) + " · " + comoEsta + "</span>";
          }).join("") + "</div>";
      }
      html += '<div class="aviso ' + (par.outra_nota ? "atencao" : "info")
            + '">' + texto + "</div>";
    }

    html += ficha("O lançamento (a SP inteira)", d.lancamento || []);

    if (!d.candidatas || !d.candidatas.length) {
      html += '<div class="aviso atencao">Nenhuma nota deste credor foi '
            + 'encontrada na base. Isso nao quer dizer que ela nao exista — '
            + 'pode ser nota que ainda nao foi importada, ou emitida por outro '
            + 'CNPJ do mesmo grupo.</div>';
    } else {
      html += d.candidatas.map((c, i) => candidata(c, i, d.corte)).join("");
    }
    corpo.innerHTML = html;

    corpo.querySelectorAll(".prova-usar").forEach(b =>
      b.addEventListener("click", async () => {
        if (!confirm("Gravar esta nota nesta SP?\n\nA categoria sai de dentro "
                     + "da propria chave. A gravacao no card do Pipefy e o "
                     + "passo seguinte.\n\nSe esta SP for parcela de um "
                     + "parcelamento, as demais parcelas da MESMA nota "
                     + "recebem a mesma associacao.")) return;
        b.disabled = true;
        try {
          const r = await fetch(config.dataset.urlMao, {
            method: "POST", headers: {"Content-Type": "application/json"},
            body: JSON.stringify({sp: d.sp, chave: b.dataset.chave}),
          });
          const resp = await r.json();
          if (!resp.ok) { alert(resp.erro || "Nao consegui gravar."); return; }
          /* NADA DE `location.reload()`: aqui a janela esta aberta por cima de
             uma lista de 200 linhas, e recarregar jogaria a rolagem para o
             topo — a reclamacao dele em 13/09/2026. A janela diz o que gravou
             e fica; a lista atras se atualiza quando ele quiser. */
          const outras = resp.parcelas_irmas || [];
          const feito = document.createElement("div");
          feito.className = "associada-agora";
          feito.textContent = "✔ gravada na SP " + resp.sp_id
            + (resp.documentacao ? " · " + resp.documentacao : "")
            + (outras.length
               ? " · e mais " + outras.length + " parcela(s) da mesma nota: "
                 + outras.join(", ")
               : "");
          b.replaceWith(feito);
          corpo.querySelectorAll(".prova-usar").forEach(o => {
            o.disabled = true;
          });
          return;
        } catch (e) {
          alert("Nao consegui falar com o servidor: " + e);
        } finally { b.disabled = false; }
      }));
  }

  document.querySelectorAll(".fiscal-provas").forEach(b =>
    b.addEventListener("click", async () => {
      if (titulo) titulo.textContent = "SP " + b.dataset.sp;
      corpo.innerHTML = '<p class="cartao-dica">Carregando…</p>';
      dlg.showModal();
      try {
        const r = await fetch(config.dataset.urlComparar + "?sp="
                              + encodeURIComponent(b.dataset.sp));
        desenhar(await r.json());
      } catch (e) {
        corpo.innerHTML = '<div class="aviso atencao">Nao consegui falar com o '
                        + 'servidor: ' + e + '</div>';
      }
    }));
})();


/* ---------------------------------------------------------------------------
   TODO BOTAO QUE FAZ ALGUMA COISA TEM DE DIZER QUE ESTA FAZENDO.

   Reclamacao do dono em 13/09/2026, e ele diz que e geral: *"eu estou vendo que
   e muito comum acontecer isso: os botoes que deveriam, apos o clique,
   determinar alguma acao, ou mostrar a acao que esta sendo executada, ele nao
   mostra. Voce fica cego, sem saber se esta acontecendo alguma coisa ou nao."*

   Ele tem razao, e o caso que mais dói e o do formulario que recarrega a
   pagina: entre o clique e a tela voltar podem passar VARIOS SEGUNDOS — a
   equalizacao de credor reescreve centenas de SPs, uma de cada vez, pelo mesmo
   caminho que grava banco, fila, log e planilha. Nesse intervalo a tela fica
   exatamente igual, e quem clicou conclui que o botao nao funcionou. Aí clica
   de novo.

   ESTE BLOCO NAO SABE O QUE CADA BOTAO FAZ, e nao precisa: ele so trata o
   envio de formulario, que e o momento em que a pagina vai embora e nao volta
   na hora. Um por um, cada tela teria de lembrar — e e por isso que este
   defeito aparecia em tantos lugares.

   O QUE ELE NAO FAZ: mexer em botao de JavaScript (os que chamam o servidor
   por tras e ja tratam o proprio estado), nem em formulario de filtro, que se
   reenvia sozinho a cada caixa marcada e ficaria piscando "Aguarde" o tempo
   todo.
--------------------------------------------------------------------------- */
(function () {
  const PALAVRA = "Aguarde…";

  function ocupar(botao) {
    if (!botao || botao.dataset.ocupado) return;
    botao.dataset.ocupado = "1";
    // A LARGURA E TRAVADA ANTES de trocar o texto: sem isso o botao encolhe ou
    // cresce no meio do clique, e a tela "pula" na cara de quem apertou.
    const caixa = botao.getBoundingClientRect();
    if (caixa.width) botao.style.minWidth = Math.ceil(caixa.width) + "px";
    botao.dataset.textoAntes = botao.textContent;
    botao.textContent = PALAVRA;
    botao.classList.add("ocupado");
    // `disabled` num botao de submit CANCELA o envio em alguns navegadores se
    // aplicado cedo demais; por isso o desligamento espera o proximo quadro.
    setTimeout(() => { botao.disabled = true; }, 0);
  }

  document.addEventListener("submit", e => {
    const form = e.target;
    if (!(form instanceof HTMLFormElement)) return;
    // Formulario de filtro se reenvia sozinho o tempo todo: marcaria "Aguarde"
    // a cada caixa e viraria ruido.
    if (form.id === "form-filtros" || form.dataset.semAguarde) return;
    /* ⚠️ O BOTAO "FECHAR" DAS JANELAS NAO E UM ENVIO — E O DEFEITO QUE ESTE
       BLOCO CRIOU no dia em que nasceu (13/09/2026).

       `<form method="dialog">` e como o proprio navegador fecha um <dialog>:
       ele dispara `submit`, mas NAO vai a lugar nenhum. Este bloco tratava
       aquilo como ida ao servidor, trocava o "fechar" por "Aguarde…" e
       desligava o botao. Como a janela e uma so e fica na pagina, da segunda
       vez em diante ela abria SEM o fechar — preso em "Aguarde…" ate o
       destravamento de um minuto.

       Relato do dono: *"eu clico que ver os dados, da um bug, o link de fechar
       nao aparece, fica em aguardando..."*. Era isto, e nao tinha a ver com o
       tipo da sugestao. */
    if ((form.getAttribute("method") || "").toLowerCase() === "dialog") return;
    // O botao que de fato enviou, quando da para saber; senao, o primeiro.
    const botao = (e.submitter && e.submitter.tagName === "BUTTON")
        ? e.submitter
        : form.querySelector("button[type=submit], button:not([type])");
    ocupar(botao);

    // REDE CAIU OU O SERVIDOR DEMOROU DEMAIS: o botao volta ao normal depois
    // de um minuto. Deixar "Aguarde" para sempre numa tela que nao recarregou
    // seria trocar um engano por outro.
    setTimeout(() => {
      if (!botao || !botao.dataset.ocupado) return;
      botao.disabled = false;
      botao.textContent = botao.dataset.textoAntes || botao.textContent;
      botao.classList.remove("ocupado");
      delete botao.dataset.ocupado;
    }, 60000);
  }, true);
})();

/* ==========================================================================
   AS SPs POR TRÁS DE CADA NOME, na tela de credores.

   Pedido do dono em 13/09/2026: *"eu estou diante de um determinado CNPJ, aí
   aparecem várias opções (…) ele marca aqui uma, duas, três, quatro SPs que é
   de uma outra locadora que não tem nada a ver, ou seja, aqui foi claramente
   um erro. Só que a partir daqui eu não consigo ir a essas SPs que estão
   erradas. Só pra poder confirmar se eu posso realmente aplicar ou não, eu
   precisaria ver essas SPs e entender onde foi o erro."*

   A tela pedia decisão e escondia o dado da decisão. Abre POR CIMA, como todo
   o resto do módulo — sair da tela no meio de uma escolha perde a escolha.
   ========================================================================== */
(function () {
  var cfg = document.getElementById("credores-config");
  var caixa = document.getElementById("sps-do-nome");
  if (!cfg || !caixa) { return; }
  var titulo = document.getElementById("sps-do-nome-titulo");
  var corpo = document.getElementById("sps-do-nome-corpo");

  function escapar(t) {
    var d = document.createElement("div");
    d.textContent = t == null ? "" : String(t);
    return d.innerHTML;
  }

  function desenhar(dados, nome) {
    if (!dados.ok) {
      corpo.innerHTML = '<p class="aviso">Não consegui buscar as SPs: '
        + escapar(dados.erro || "erro desconhecido") + "</p>";
      return;
    }
    var sps = dados.sps || [];
    if (!sps.length) {
      corpo.innerHTML = '<p class="cartao-dica">Nenhuma SP escrita com este '
        + "nome. Se isso aparecer, a contagem da tela e a base discordam — "
        + "vale avisar.</p>";
      return;
    }
    /* ⚠️ A CAIXA DE MARCAR POR SP — *"as vezes nao queremos renomear todos os
       lancamentos. O erro pode ter sido no CNPJ e nao somente o nome. Preciso
       poder nao marcar algum."*

       O caso que ele descreve e o que esta tela mais erra: quatro SPs com o
       nome de uma locadora e o CNPJ de outra. Reescrever as quatro APAGA a
       unica pista de que alguem digitou o CNPJ errado — depois disso elas
       ficam identicas as certas e ninguem mais acha o erro. */
    var linhas = sps.map(function (s) {
      var fora = jaEstaDeFora(s.id);
      return "<tr><td><input type=\"checkbox\" class=\"marcar-sp\" "
        + 'data-sp="' + escapar(s.id) + '"' + (fora ? "" : " checked")
        + ' title="Desmarque para NAO reescrever o nome desta SP"></td>'
        + "<td class=\"id\">" + escapar(s.id) + "</td>"
        + "<td>" + escapar(s.credor) + "</td>"
        + "<td>" + escapar(s.valor) + "</td>"
        + "<td>" + escapar(s.vencimento) + "</td>"
        + "<td>" + escapar(s.status) + "</td>"
        + "<td class=\"cartao-dica\">" + escapar(s.descricao) + "</td>"
        + "<td>" + (s.card
          ? '<a href="' + escapar(s.card) + '" target="_blank" rel="noopener">card</a>'
          : "—") + "</td></tr>";
    }).join("");
    /* O TETO É DITO, e não escondido: uma lista cortada em silêncio faria a
       conferência concluir o contrário do que os dados dizem. */
    var aviso = sps.length >= (dados.teto || 50)
      ? '<p class="cartao-dica">Mostrando as ' + sps.length
        + " mais recentes. Há mais SPs com este nome.</p>"
      : "";
    corpo.innerHTML = '<p class="cartao-dica">' + sps.length
      + " SP(s) escritas como <b>" + escapar(nome) + "</b>. "
      + "<b>Desmarque</b> as que NÃO devem ser renomeadas — use isso quando "
      + "desconfiar de que o erro foi no CNPJ, e não no nome.</p>"
      + '<div style="max-height:60vh; overflow:auto">'
      + '<table class="sps"><thead><tr><th></th><th>SP</th>'
      + "<th>Credor escrito</th>"
      + "<th>Valor</th><th>Vencimento</th><th>Pagamento</th><th>Descrição</th>"
      + "<th>Card</th></tr></thead><tbody>" + linhas + "</tbody></table></div>"
      + aviso;

    corpo.querySelectorAll(".marcar-sp").forEach(function (caixa) {
      caixa.addEventListener("change", function () {
        marcar(caixa.dataset.sp, caixa.checked);
      });
    });
  }

  /* ONDE A EXCLUSÃO FICA GUARDADA: num <input hidden> DENTRO do formulário
     daquele fornecedor. Assim ela viaja com o "Usar este" sem estado nenhum
     em variável solta — fechar a janela, reabrir, recarregar: o que estiver no
     formulário é o que vale. */
  function formularioDo(documento) {
    var campos = document.querySelectorAll('input[name="documento"]');
    for (var i = 0; i < campos.length; i++) {
      if (campos[i].value === documento) { return campos[i].closest("form"); }
    }
    return null;
  }

  var documentoAberto = "";

  function jaEstaDeFora(spId) {
    var f = formularioDo(documentoAberto);
    if (!f) { return false; }
    return !!f.querySelector('input[name="nao_reescrever"][value="'
                             + spId + '"]');
  }

  function marcar(spId, entra) {
    var f = formularioDo(documentoAberto);
    if (!f) { return; }
    var existente = f.querySelector('input[name="nao_reescrever"][value="'
                                    + spId + '"]');
    if (entra) {
      if (existente) { existente.remove(); }
    } else if (!existente) {
      var campo = document.createElement("input");
      campo.type = "hidden";
      campo.name = "nao_reescrever";
      campo.value = spId;
      f.appendChild(campo);
    }
    avisarQuantasDeFora(f);
  }

  /* O QUE FICOU DE FORA APARECE NA TELA, ao lado do botão. Exclusão que só
     existe dentro de uma janela fechada é exclusão que se esquece — e aí ele
     clica em "Usar este" achando que vai renomear tudo.

     Conta AS DUAS SELEÇÕES: o grupo inteiro que ele desmarcou na lista e a SP
     avulsa que ele desmarcou dentro da janela. Elas são somadas SEPARADAS de
     propósito — uma SP tirada a dedo de um grupo que ficou ligado seria
     contada duas vezes se virassem um número só. */
  function avisarQuantasDeFora(f) {
    if (!f) { return; }
    var avulsas = f.querySelectorAll('input[name="nao_reescrever"]').length;
    var desmarcados = f.querySelectorAll(
      'input[type=checkbox][name^="aplicar-"]:not(:checked)');
    var spsDosGrupos = 0;
    desmarcados.forEach(function (c) {
      spsDosGrupos += parseInt(c.dataset.sps || "0", 10) || 0;
    });
    var recado = f.querySelector(".sps-de-fora");
    if (!avulsas && !desmarcados.length) {
      if (recado) { recado.remove(); }
      return;
    }
    if (!recado) {
      recado = document.createElement("span");
      recado.className = "sps-de-fora";
      var botao = f.querySelector("button[type=submit]");
      if (botao) { botao.parentNode.insertBefore(recado, botao.nextSibling); }
      else { f.appendChild(recado); }
    }
    var partes = [];
    if (desmarcados.length) {
      partes.push(desmarcados.length === 1
        ? "1 grupo fora (" + spsDosGrupos + " SP(s))"
        : desmarcados.length + " grupos fora (" + spsDosGrupos + " SP(s))");
    }
    if (avulsas) {
      partes.push(avulsas === 1 ? "1 SP avulsa fora"
                                : avulsas + " SPs avulsas fora");
    }
    recado.textContent = partes.join(" · ") + ": não serão renomeadas";
  }

  /* A SEGUNDA SELEÇÃO — quais grupos de SPs vão ser reescritos.

     Pedido do dono em 15/09/2026: *"você propõe qual selecionar pra poder
     equalizar o nome do fornecedor, só que da lista às vezes tem grupos de SPs
     que eu não quero alterar. Ou seja, tem que ter duas seleções: a do nome, e
     em quais grupos vamos aplicar."*

     A caixa em si é HTML puro e funciona sem JavaScript nenhum — quem lê o que
     ficou marcado é o servidor. O que este bloco faz é só o aviso: contar o que
     ficou de fora, e apagar o grupo que já está com o nome escolhido. */
  document.addEventListener("change", function (ev) {
    var alvo = ev.target;
    if (!alvo || !alvo.name) { return; }
    if (alvo.type === "checkbox" && alvo.name.indexOf("aplicar-") === 0) {
      avisarQuantasDeFora(alvo.closest("form"));
    } else if (alvo.type === "radio" && alvo.name === "nome") {
      apagarGrupoIgual(alvo.closest("form"));
    }
  });

  /* O GRUPO QUE JÁ ESTÁ COM O NOME ESCOLHIDO não muda nada: aquelas SPs já
     estão escritas assim. Deixar a caixa dele com cara de caixa comum convida
     a pergunta "desmarquei e não aconteceu nada, está quebrado?". */
  function apagarGrupoIgual(f) {
    if (!f) { return; }
    var escolhido = f.querySelector('input[name="nome"]:checked');
    var nome = escolhido ? escolhido.value : "";
    f.querySelectorAll(".credor-grupo").forEach(function (g) {
      var caixa = g.querySelector('input[type=checkbox][name^="aplicar-"]');
      var igual = caixa && caixa.value === nome;
      g.classList.toggle("grupo-igual", !!igual);
      var nota = g.querySelector(".grupo-nota");
      if (igual && !nota) {
        nota = document.createElement("span");
        nota.className = "grupo-nota";
        nota.textContent = "— já está com este nome";
        g.appendChild(nota);
      } else if (!igual && nota) {
        nota.remove();
      }
    });
  }

  document.querySelectorAll("form.credor-caso").forEach(apagarGrupoIgual);

  document.addEventListener("click", function (ev) {
    var botao = ev.target.closest && ev.target.closest(".ver-sps-do-nome");
    if (!botao) { return; }
    /* O botão vive DENTRO do <label> da opção: sem isto, clicar em "ver as
       SPs" marcaria o rádio daquela opção — a tela decidiria por ele só por
       ele ter pedido para conferir. */
    ev.preventDefault();
    ev.stopPropagation();

    var nome = botao.dataset.nome || "";
    documentoAberto = botao.dataset.documento || "";
    titulo.textContent = "SPs escritas como “" + nome + "”";
    corpo.innerHTML = '<p class="cartao-dica">Buscando…</p>';
    if (typeof caixa.showModal === "function") { caixa.showModal(); }

    var dados = new FormData();
    dados.append("documento", botao.dataset.documento || "");
    (botao.dataset.grafias || nome).split("\n").forEach(function (g) {
      if (g.trim()) { dados.append("grafia", g); }
    });

    fetch(cfg.dataset.urlSps, {
      method: "POST", body: dados, credentials: "same-origin"
    }).then(function (r) { return r.json(); })
      .then(function (d) { desenhar(d, nome); })
      .catch(function (e) {
        corpo.innerHTML = '<p class="aviso">Não consegui buscar as SPs: '
          + escapar(e && e.message) + "</p>";
      });
  });
})();

/* ==========================================================================
   "USAR ESTE" SEM A TELA SUBIR, NA TELA DE CREDORES.

   Reclamacao do dono em 13/09/2026, com a tela ja publicada: *"clico usar
   este, continua subindo a tela. Clico em dois e acho que ele somente resolve
   um."*

   A CAUSA: cada fornecedor e um `<form method="post">` proprio, e cada envio
   era uma pagina inteira indo e voltando. Duas consequencias, e ele viu as
   duas: a rolagem voltava para o topo de uma lista longa, e o segundo clique
   ABORTAVA o primeiro, que ainda estava no ar — por isso "so resolve um".

   Agora o envio vai por tras. Cada caso se resolve no lugar onde esta, e
   varios podem estar gravando ao mesmo tempo.

   SEM JAVASCRIPT A TELA CONTINUA FUNCIONANDO: o formulario e de verdade, o
   metodo e POST de verdade, e a rota so responde diferente para quem manda o
   cabecalho. Isto aqui e melhoria, nao a unica porta.
   ========================================================================== */
(function () {
  var casos = document.querySelectorAll("form.credor-caso");
  if (!casos.length) { return; }

  function resolver(form, dados) {
    var caixa = document.createElement("div");
    caixa.className = "cartao credor-resolvido";
    var nome = (dados.nomes && dados.nomes[0]) || "";
    /* O QUE FICOU DE FORA VAI JUNTO NO RECADO. Ele desmarcou grupo e SP de
       propósito, e o retorno tem de dizer que foi respeitado — senão a única
       forma de conferir seria reabrir a tela e recontar. */
    var deFora = dados.de_fora
      ? " " + dados.de_fora + " SP(s) você deixou de fora — continuam como estão."
      : "";
    caixa.innerHTML = '<b>✔ ' + (nome ? nome.replace(/[<>&]/g, "") : "aplicado")
      + "</b> <span class=\"cartao-dica\">— " + (dados.sps || 0)
      + " SP(s) reescrita(s)." + deFora
      + " A planilha é atualizada na próxima sincronização.</span>";
    /* O bloco da Receita vem LOGO DEPOIS do formulario; some junto, senao
       fica uma sugestao orfa embaixo de um caso ja decidido. */
    var depois = form.nextElementSibling;
    if (depois && depois.classList
        && depois.classList.contains("consulta-receita")) {
      depois.remove();
    }
    form.replaceWith(caixa);
  }

  casos.forEach(function (form) {
    form.addEventListener("submit", function (ev) {
      ev.preventDefault();
      var botao = form.querySelector("button[type=submit]");
      if (botao) { botao.disabled = true; botao.textContent = "gravando…"; }

      fetch(form.action, {
        method: "POST",
        body: new FormData(form),
        credentials: "same-origin",
        headers: {"X-Sem-Recarregar": "1"},
      }).then(function (r) { return r.json(); })
        .then(function (d) {
          if (!d.ok) { throw new Error(d.erro || "não consegui gravar"); }
          resolver(form, d);
        })
        .catch(function (e) {
          if (botao) { botao.disabled = false; botao.textContent = "Usar este"; }
          var erro = document.createElement("div");
          erro.className = "associada-erro";
          erro.textContent = "✕ " + (e && e.message ? e.message : e);
          form.appendChild(erro);
        });
    });
  });
})();

/* ==========================================================================
   CONSULTAR O CNPJ NA RECEITA SEM A TELA SUBIR.

   Reclamacao do dono em 13/09/2026: *"quando consulta o nome na Receita, a
   tela sobe. O resultado deveria aparecer flutuante, ou de forma que nao mexa
   na tela."*

   A CAUSA: o botao era um envio de pagina inteira, e a resposta voltava como
   um aviso no ALTO da tela. Ou seja: a resposta chegava longe da pergunta,
   numa lista que pode ter dezenas de fornecedores, e ainda perdia o lugar onde
   ele estava lendo.

   Agora a consulta vai por tras e a resposta e escrita EXATAMENTE onde a
   pergunta foi feita — logo acima do proprio botao. A rolagem nao se mexe.

   SEM JAVASCRIPT CONTINUA FUNCIONANDO: o formulario e de verdade, e a rota so
   responde diferente para quem manda o cabecalho.
   ========================================================================== */
(function () {
  var formularios = document.querySelectorAll("form.consulta-form");
  if (!formularios.length) { return; }

  function limpo(t) {
    var d = document.createElement("div");
    d.textContent = t == null ? "" : String(t);
    return d.innerHTML;
  }

  function escrever(form, d) {
    /* Substitui a linha da Receita que ja exista para este fornecedor, em vez
       de empilhar uma nova a cada "consultar de novo". */
    var anterior = form.parentNode.querySelector(".consulta-receita");
    var caixa = document.createElement("div");
    var agora = new Date().toLocaleString("pt-BR");

    if (!d.ok || d.erro_receita) {
      caixa.className = "consulta-receita erro";
      caixa.innerHTML = "<b>Receita:</b> "
        + limpo(d.erro_receita || d.erro || "não consegui consultar")
        + " <small>tentado em " + limpo(agora) + "</small>";
    } else {
      caixa.className = "consulta-receita";
      caixa.innerHTML = "<b>Receita:</b> " + limpo(d.razao_social)
        + (d.fantasia ? ' · fantasia "' + limpo(d.fantasia) + '"' : "")
        + (d.situacao ? " · " + limpo(d.situacao) : "")
        + (d.municipio ? " · " + limpo(d.municipio) + "/" + limpo(d.uf) : "")
        + " <small>consultado em " + limpo(agora) + "</small>";
    }

    if (anterior) { anterior.replaceWith(caixa); }
    else { form.parentNode.insertBefore(caixa, form); }
  }

  formularios.forEach(function (form) {
    form.addEventListener("submit", function (ev) {
      ev.preventDefault();
      var botao = form.querySelector("button[type=submit]");
      var antes = botao ? botao.textContent : "";
      if (botao) { botao.disabled = true; botao.textContent = "consultando…"; }

      fetch(form.action, {
        method: "POST",
        body: new FormData(form),
        credentials: "same-origin",
        headers: {"X-Sem-Recarregar": "1"},
      }).then(function (r) { return r.json(); })
        .then(function (d) { escrever(form, d); })
        .catch(function (e) {
          escrever(form, {ok: false,
                          erro: "não consegui falar com o servidor: " + e});
        })
        .then(function () {
          if (botao) {
            botao.disabled = false;
            botao.textContent = "↻ consultar de novo";
          }
        });
    });
  });
})();

// O "Marcar Pago" também grava data, comprovante e conta lidos do card
// (08/10/2026). Só incomoda com um alerta quando algo ficou de fora.
// A JANELA DAS PRESAS DO AGENDAR (17/10/2026). O dono: *"era para ter algum
// modal de alerta toda vez que a gente fosse tentar colocar agendar (…) alguma
// coisa que não esteja validado, que não esteja com a chave Pix atualizada"*.
// Lista cada SP recusada com o motivo; se sobrou alguma liberada, oferece
// agendar só elas (`agendarLiberadas(ids)`).
function janelaDasPresas(d, rotulo, agendarLiberadas) {
  const esc = t => String(t == null ? "" : t).replace(/[&<>"]/g,
      c => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;"}[c]));
  const antiga = document.getElementById("dialogo-presas");
  if (antiga) antiga.remove();
  const dlg = document.createElement("dialog");
  dlg.className = "dialogo";
  dlg.id = "dialogo-presas";
  const liberadas = d.liberadas || [];
  dlg.innerHTML =
    '<h3>🔒 Não dá para "' + esc(rotulo) + '" ' + d.presas.length + " SP(s)</h3>" +
    '<p class="cartao-dica">Trate cada uma antes: valide (pede a senha de validação), ' +
    "atualize a chave Pix no card ou ponha a obra. Nada foi gravado.</p>" +
    '<div class="tabela-rolagem livre" style="max-height:50vh"><table class="sps"><thead><tr>' +
    "<th>SP</th><th>Motivo</th></tr></thead><tbody>" +
    d.presas.map(p => "<tr><td><b>" + esc(p.id) + "</b></td><td>" +
      p.motivos.map(m => '<span class="selo ' + (m.indexOf("valid") >= 0 ? "validar"
        : (m.indexOf("Pix") >= 0 ? "pix-atualizar" : "atualizar-sp")) + '">' + esc(m) + "</span>")
        .join(" ") + "</td></tr>").join("") +
    "</tbody></table></div>" +
    '<div class="lat-acoes" style="margin-top:12px">' +
    (liberadas.length ? '<button type="button" class="btn" id="presas-seguir">' + esc(rotulo) +
      " só as " + liberadas.length + " liberada(s)</button>" : "") +
    '<button type="button" class="btn secundario" id="presas-fechar">Fechar</button></div>';
  document.body.appendChild(dlg);
  dlg.querySelector("#presas-fechar").addEventListener("click", () => dlg.close());
  const seguir = dlg.querySelector("#presas-seguir");
  if (seguir) seguir.addEventListener("click", async () => {
    seguir.disabled = true;
    try { await agendarLiberadas(liberadas); }
    catch (e) { alert("Falhou a comunicação com o servidor: " + e); seguir.disabled = false; }
  });
  dlg.showModal();
}

function resumoDoComplemento(c) {
  if (!c) return "";
  const linhas = [];
  if (c.erro) linhas.push(c.erro);
  Object.entries(c.sps || {}).forEach(([id, s]) => {
    if (s.erro) linhas.push(`SP ${id}: ${s.erro}`);
    else if (s.faltou && s.faltou.length)
      linhas.push(`SP ${id}: o card não tem ${s.faltou.join(", ")}`);
  });
  return linhas.length
    ? "Marcado como Pago. Data, comprovante e conta vêm do card — o que ficou de fora:\n\n"
      + linhas.slice(0, 15).join("\n") + (linhas.length > 15 ? "\n…" : "")
    : "";
}

// --- Celular: os filtros recolhidos (10/10/2026) -----------------------------
// No celular só a busca fica à vista; o resto dos filtros abre neste botão.
(function () {
  const botao = document.getElementById("btn-filtros-celular");
  if (!botao) return;
  const lateral = botao.closest(".filtros");
  const ativos = lateral.querySelectorAll(".filtro input:checked:not([value='']), .filtro-badge").length;
  if (ativos) botao.textContent = "Mais filtros ▾ (em uso)";
  botao.addEventListener("click", () => {
    const aberto = lateral.classList.toggle("aberto-celular");
    botao.setAttribute("aria-expanded", aberto ? "true" : "false");
    botao.textContent = aberto ? "Fechar filtros ▴" : (ativos ? "Mais filtros ▾ (em uso)" : "Mais filtros ▾");
  });
})();

// --- Ver anexo e comprovante numa janela (10/10/2026) ------------------------
// O dono: *"sempre remetem ao download, sendo que muitas vezes deseja-se apenas
// dar uma olhada rápida (…) num modal; daí, se quiser, clicamos para download.
// No Pipefy é assim."* Todo link com `data-previa` abre aqui. Drive: a página
// de pré-visualização do próprio Drive. Dropbox e Pipefy: o servidor entrega
// "para ver" (`previa_arquivo.py`). O resto abre em outra aba, como antes.
// Ctrl+clique continua abrindo/baixando direto.
(function () {
  const urlVer = document.body.dataset.urlArquivoVer;
  if (!urlVer) return;
  const DRIVE = /drive\.google\.com\/(?:file\/d\/([\w-]+)|open\?id=([\w-]+)|uc\?[^ ]*id=([\w-]+))/;
  // Os endereços que o servidor busca — a mesma lista de `previa_arquivo.HOSTS`.
  const PELO_SERVIDOR = /^https?:\/\/([^/]+\.)?(dropbox\.com|dropboxusercontent\.com|pipefy\.com|amazonaws\.com|storage\.googleapis\.com)(\/|$)/i;
  // Documento, planilha ou apresentação do Google: a pré-visualização dele.
  const DOCS = /docs\.google\.com\/(document|spreadsheets|presentation)\/d\/([\w-]+)/;
  let dlg = null;

  function janela() {
    if (dlg) return dlg;
    dlg = document.createElement("dialog");
    dlg.className = "dialogo-previa";
    dlg.innerHTML = '<div class="previa-cab"><b class="previa-titulo"></b><span class="previa-botoes">' +
      '<a class="btn secundario previa-baixar" target="_blank" rel="noopener">Baixar</a>' +
      '<a class="btn secundario previa-aba" target="_blank" rel="noopener">Abrir em outra aba</a>' +
      '<button type="button" class="btn previa-fechar">Fechar</button></span></div>' +
      '<iframe class="previa-moldura" title="Pré-visualização"></iframe>';
    document.body.appendChild(dlg);
    dlg.querySelector(".previa-fechar").addEventListener("click", () => dlg.close());
    dlg.addEventListener("click", e => { if (e.target === dlg) dlg.close(); });
    dlg.addEventListener("close", () => {
      const q = dlg.querySelector("iframe");
      q.removeAttribute("srcdoc");
      q.src = "about:blank";
    });
    return dlg;
  }

  function linkDeBaixar(url) {
    if (/dropbox\.com/i.test(url)) {
      return /[?&]dl=0/.test(url) ? url.replace(/([?&])dl=0/, "$1dl=1")
           : (/[?&](dl|raw)=1/.test(url) ? url : url + (url.includes("?") ? "&" : "?") + "dl=1");
    }
    const d = url.match(DRIVE);
    if (d) return "https://drive.google.com/uc?export=download&id=" + (d[1] || d[2] || d[3]);
    return url;
  }

  document.addEventListener("click", e => {
    const a = e.target.closest("a[data-previa]");
    if (!a || e.ctrlKey || e.metaKey || e.shiftKey || e.button !== 0) return;
    const url = a.dataset.previa;
    // Endereço DESTE sistema ("/analisesps/…", 02/12/2026: a página do comprovante):
    // abre direto na janela.
    const daqui = /^\/analisesps\//.test(url);
    if (!daqui && !/^https?:\/\//i.test(url)) return;   // não é link: abre como antes
    const d = url.match(DRIVE);
    const doc = url.match(DOCS);
    let moldura = "";
    if (daqui) moldura = url;
    else if (d) moldura = "https://drive.google.com/file/d/" + (d[1] || d[2] || d[3]) + "/preview";
    else if (doc) moldura = "https://docs.google.com/" + doc[1] + "/d/" + doc[2] + "/preview";
    else if (PELO_SERVIDOR.test(url)) moldura = urlVer + "?u=" + encodeURIComponent(url);
    // 13/10/2026 — o dono: *"que seja padrão, para anexos e para comprovante"*.
    // A JANELA ABRE SEMPRE. Endereço fora da lista (o servidor não busca em
    // qualquer lugar da internet, por segurança) mostra de onde é o arquivo e
    // os botões — em vez de cair no download sem perguntar.
    e.preventDefault();
    e.stopPropagation();                  // não abre também a ficha (toque no celular)
    const j = janela();
    j.querySelector(".previa-titulo").textContent = a.dataset.titulo || a.title || "Arquivo";
    j.querySelector(".previa-baixar").href = linkDeBaixar(url);
    j.querySelector(".previa-aba").href = url;
    const quadro = j.querySelector("iframe");
    if (moldura) {
      quadro.removeAttribute("srcdoc");
      quadro.src = moldura;
    } else {
      let host = "";
      try { host = new URL(url).hostname; } catch (err) { host = url; }
      quadro.removeAttribute("src");
      quadro.srcdoc = '<div style="font:14px system-ui,sans-serif;color:#1f2937;padding:40px;text-align:center">' +
        "Este arquivo está em <b>" + host.replace(/[<>&"]/g, "") + "</b>, um endereço que não abre aqui " +
        "dentro.<br>Use <b>Abrir em outra aba</b> ou <b>Baixar</b>, acima.<br><br>" +
        '<small style="color:#6b7280">Se os anexos costumam vir deste endereço, avise — ele pode entrar na lista.</small></div>';
    }
    if (!j.open) j.showModal();
  }, true);
})();

// --- Substituir o comprovante, na ficha (14/10/2026) ------------------------
// Delegado no documento: a ficha também chega dentro da janela (modal).
document.addEventListener("submit", async e => {
  const form = e.target.closest("form.form-substituir-comprovante");
  if (!form) return;
  e.preventDefault();
  const msg = form.querySelector(".sc-msg");
  const dados = new FormData(form);
  const temArquivo = form.arquivo.files && form.arquivo.files.length;
  if (!temArquivo && !String(dados.get("link") || "").trim()) {
    msg.textContent = "Escolha o arquivo ou cole o link.";
    return;
  }
  if (!confirm("Trocar o comprovante desta SP?\n\nO link novo vai para a planilha; o de antes fica registrado no Log.")) return;
  const botao = form.querySelector("button");
  botao.disabled = true;
  msg.textContent = temArquivo ? "Guardando o arquivo no Dropbox…" : "Gravando…";
  try {
    const r = await fetch(form.dataset.url, {method: "POST", body: dados});
    const d = await r.json();
    if (!d.ok) throw new Error(d.erro || ("HTTP " + r.status));
    msg.textContent = "Comprovante substituído.";
    const link = form.closest(".ficha-links").querySelector("a.ficha-comprovante");
    if (link) { link.href = d.link; link.dataset.previa = d.link; }
    form.reset();
  } catch (err) {
    msg.textContent = "Não deu certo: " + err.message;
  } finally {
    botao.disabled = false;
  }
});


// ---------------------------------------------------------------------------
// CANCELAR SP PELO SISTEMA (26/11/2026). O dono: *"antes de cancelar, abre um modal
// listando o que vai ser cancelado, para a gente em seguida fazer a confirmação"*.
// Uma janela só, para a barra (Solicitações e Lote) e para a ficha: ela mesma se
// monta. `urls` traz `urlPrevia` e `urlConfirmar` (os data-* do botão).
// ---------------------------------------------------------------------------
window.abrirCancelarSP = async function (ids, urls) {
  const esc = t => String(t == null ? "" : t).replace(/[&<>"]/g,
      c => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;"}[c]));
  let dlg = document.getElementById("dialogo-cancelar-sp");
  if (!dlg) {
    dlg = document.createElement("dialog");
    dlg.id = "dialogo-cancelar-sp";
    dlg.className = "dialogo";
    document.body.appendChild(dlg);
  }
  dlg.innerHTML = `<button type="button" class="btn secundario dialogo-fechar" data-fechar>Fechar</button>
    <h3>Cancelar SP <small>${ids.length} marcada(s)</small></h3>
    <div class="cs-corpo"><p class="cartao-dica">Conferindo as SPs…</p></div>
    <div class="gd-botoes cs-botoes" hidden>
      <span class="cartao-dica cs-resumo"></span>
      <button type="button" class="btn secundario" data-fechar>Voltar</button>
      <button type="button" class="btn perigo cs-confirmar">Confirmar o cancelamento</button>
    </div>`;
  dlg.querySelectorAll("[data-fechar]").forEach(b => b.addEventListener("click", () => dlg.close()));
  if (!dlg.open) dlg.showModal();
  const corpo = dlg.querySelector(".cs-corpo");
  const post = async (url, corpoJson) => {
    const r = await fetch(url, {method: "POST", headers: {"Content-Type": "application/json"},
                                body: JSON.stringify(corpoJson)});
    const d = await r.json();
    if (!d.ok) throw new Error(d.erro || ("HTTP " + r.status));
    return d;
  };
  let vista;
  try { vista = await post(urls.urlPrevia, {ids}); }
  catch (e) { corpo.innerHTML = `<div class="aviso erro">Não consegui conferir: ${esc(e.message)}</div>`; return; }
  const vao = vista.vao;
  corpo.innerHTML = `
    <p class="cartao-dica">Só vai a SP com status <b>Pagar</b> e <b>sem agendamento</b>; paga,
      agendada ou já cancelada fica de fora — mude o status ou desagende antes.</p>
    <p>Para cada SP abaixo será criado no Pipefy um <b>card de pedido de cancelamento</b>
      (procedimento "Cancelar SP", motivo "Cancelado pelo Sistema AnaliseSPs"). A automação do
      Make faz o cancelamento; a SP aparece como <b>Cancelado</b> depois, na sincronização.
      <b>Não tem volta por aqui</b> — desfazer é no Pipefy.</p>
    <div class="tabela-rolagem livre"><table class="tabela-omie">
      <thead><tr><th>SP</th><th>Credor</th><th>Obra</th><th class="num">Valor</th><th>Venc.</th><th>Status</th><th>Agendado</th><th></th></tr></thead>
      <tbody>${vista.sps.map(s => `<tr class="${vao.includes(s.id) ? "" : "cs-fora"}">
        <td>${esc(s.id)}</td><td>${esc(s.credor) || "—"}</td><td>${esc(s.obra)}</td>
        <td class="num">${esc(s.valor)}</td><td>${esc(s.vencimento)}</td><td>${esc(s.status) || "—"}</td>
        <td>${esc(s.agendado) || "—"}</td>
        <td>${!s.achada ? '<span class="omie-erro">não encontrada — não vai</span>'
             : s.bloqueio ? `<span class="${s.cancelada ? "cartao-dica" : "omie-erro"}">${esc(s.bloqueio)} — não vai</span>`
             : s.pedido ? `<span class="omie-erro" title="Confirmar cria OUTRO card">⚠ ${esc(s.pedido)}</span>` : ""}</td>
      </tr>`).join("")}</tbody></table></div>`;
  const botoes = dlg.querySelector(".cs-botoes");
  const confirmar = dlg.querySelector(".cs-confirmar");
  const resumo = dlg.querySelector(".cs-resumo");
  botoes.hidden = false;
  confirmar.disabled = !vao.length;
  confirmar.textContent = vao.length ? `Confirmar o cancelamento (${vao.length})` : "Nada a cancelar";
  confirmar.addEventListener("click", async () => {
    confirmar.disabled = true;
    resumo.textContent = "Criando os cards no Pipefy…";
    try {
      const d = await post(urls.urlConfirmar, {ids: vao});
      const erros = Object.entries(d.erros || {});
      corpo.innerHTML = `
        ${d.criados.length ? `<div class="aviso">✓ ${d.criados.length} pedido(s) de cancelamento criado(s) no Pipefy.
          O Make termina o cancelamento; a SP aparece como Cancelado na próxima sincronização.</div>` : ""}
        ${erros.length ? `<div class="aviso erro"><b>${erros.length} não foram criados</b> — nada mudou nelas:
          ${erros.map(([sp, e]) => `<br>SP ${esc(sp)}: ${esc(e)}`).join("")}</div>` : ""}
        <ul class="cs-criados">${d.criados.map(c => `<li>SP ${esc(c.sp)} → <a href="${esc(c.link)}" target="_blank" rel="noopener">card ${esc(c.card)}</a></li>`).join("")}</ul>`;
      resumo.textContent = "";
      confirmar.hidden = true;
    } catch (e) {
      resumo.textContent = "Não deu certo: " + e.message;
      confirmar.disabled = false;
    }
  });
};

// O "Cancelar SP" da ficha (na tela e na janela): o botão diz qual SP.
document.addEventListener("click", e => {
  const b = e.target.closest("[data-cancelar-sp]");
  if (!b) return;
  e.preventDefault();
  window.abrirCancelarSP([b.dataset.cancelarSp], b.dataset);
});


// --- Gerar Pix (05/12/2026) -------------------------------------------------
// O dono: *"eu vou adicionar uma chave Pix, um valor (…) se for um CPF, que gere o QR
// Code e o Pix copia e cola. Se eu já tiver colocado um Pix copia e cola, aí gera só
// o QR Code (…) abre um modal (…) e ele apresenta na própria tela."* A conta é do
// servidor (`pix_brcode`, o mesmo dos pagamentos); aqui só a janela.
(function () {
  const botao = document.getElementById("ba-gerar-pix");
  const dlg = document.getElementById("dialogo-gerar-pix");
  if (!botao || !dlg) return;
  const form = dlg.querySelector("#form-gerar-pix");
  const saida = dlg.querySelector("#pix-resultado");
  const aviso = dlg.querySelector("#pix-aviso");
  botao.addEventListener("click", () => { dlg.showModal(); form.chave.focus(); });
  form.addEventListener("submit", async e => {
    e.preventDefault();
    const dados = new FormData(form);
    const enviar = form.querySelector("button[type=submit]");
    enviar.disabled = true;
    try {
      const r = await fetch(botao.dataset.url, {method: "POST", body: dados,
                                                 headers: {"Accept": "application/json"}});
      const j = await r.json();
      if (!j.ok) { saida.hidden = false; aviso.hidden = false; aviso.textContent = j.erro;
                   dlg.querySelector(".pix-saida").hidden = true; return; }
      saida.hidden = false;
      dlg.querySelector(".pix-saida").hidden = false;
      aviso.hidden = !j.aviso;
      aviso.textContent = j.aviso || "";
      dlg.querySelector("#pix-qr").src = "data:image/png;base64," + j.qr;
      dlg.querySelector("#pix-baixar").href = "data:image/png;base64," + j.qr;
      dlg.querySelector("#pix-payload").value = j.payload;
      dlg.querySelector("#pix-resumo").textContent = j.resumo || "";
    } catch (err) {
      saida.hidden = false; aviso.hidden = false; aviso.textContent = "Não consegui gerar: " + err;
    } finally { enviar.disabled = false; }
  });
  dlg.querySelector("#pix-copiar").addEventListener("click", ev => {
    const texto = dlg.querySelector("#pix-payload").value;
    const b = ev.currentTarget, antes = b.textContent;
    const feito = () => { b.textContent = "Copiado ✓"; setTimeout(() => { b.textContent = antes; }, 1800); };
    if (navigator.clipboard) navigator.clipboard.writeText(texto).then(feito, () => prompt("Copie:", texto));
    else prompt("Copie:", texto);
  });
})();
