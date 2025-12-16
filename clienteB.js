const axios = require('axios');
const readline = require('readline-sync');
const EventSourceLib = require('eventsource');
const EventSource = EventSourceLib.EventSource || EventSourceLib;

// Configurações
const GATEWAY_URL = "http://localhost:5000";
const CLIENT_ID = "ClienteB"; // Nome do cliente
let eventSource = null;

// Função para iniciar a escuta do SSE
function iniciarSSE() {
    const url = `${GATEWAY_URL}/events/${CLIENT_ID}`;
    console.log(`\n--- Conectando ao SSE em ${url} ---`);

    try {
        eventSource = new EventSource(url);

        eventSource.onmessage = function(event) {
            try {
                const dados = JSON.parse(event.data);
                // Adiciona verificação para evitar erro se o campo não existir
                const tipo = dados.tipo_evento || '';
                
                // Exibe separador apenas se houver mensagem relevante
                if (tipo || dados['ID do vencedor do leilão'] || dados['valor do lance']) {
                    console.log("\n" + "=".repeat(40));
                }
                
                if (tipo === 'leilao_vencedor' || dados['ID do vencedor do leilão']) {
                    console.log(`[NOTIFICAÇÃO] FIM DO LEILÃO ${dados['ID do leilão']}`);
                    console.log(`Vencedor: ${dados['ID do vencedor do leilão']} - Valor: R$ ${dados['valor negociado']}`);
                } 
                else if (tipo === 'link_pagamento' || dados.link) {
                    console.log(`[!!!] PARABÉNS! Link para pagamento: ${dados.link}`);
                }
                else if (tipo === 'status_pagamento' || dados.status_final) {
                    console.log(`[$$$] Atualização de Pagamento: ${(dados.status_final || '').toUpperCase()}`);
                }
                else if (dados['valor do lance']) {
                    console.log(`[NOTIFICAÇÃO] NOVO LANCE no leilão ${dados['ID do leilão']}`);
                    console.log(`Usuário: ${dados['ID do usuário']} - Valor: R$ ${dados['valor do lance']}`);
                }
                
                // Só imprime a linha final se imprimiu algo antes
                if (tipo || dados['ID do vencedor do leilão'] || dados['valor do lance']) {
                    console.log("=".repeat(40));
                    process.stdout.write("\n(Pressione ENTER no menu para atualizar visualização...)\n");
                }
            } catch (e) {
                // Ignora erros de parse JSON para não sujar o terminal
            }
        };

        eventSource.onerror = function(err) {
            // Silencia erros de conexão para não poluir o terminal durante reconexões
        };
    } catch (e) {
        console.log("Erro ao iniciar SSE:", e.message);
    }
}

async function listarLeiloes() {
    try {
        const res = await axios.get(`${GATEWAY_URL}/api/leiloes`);
        console.log("\n--- Leilões Disponíveis ---");
        if (Array.isArray(res.data)) {
            res.data.forEach(l => {
                // Formata para mostrar se teve lance ou não
                const preco = l.valor_atual || l.valor_inicial;
                const statusPreco = l.tem_lance ? "(Com Lances)" : "(Valor Inicial)";
                
                console.log(`ID: ${l.id} | Item: ${l.descricao || l.nome}`);
                console.log(`Status: ${l.status} | Preço Atual: R$ ${preco} ${statusPreco}`);
                console.log("-".repeat(30));
            });
        } else {
            console.log("Nenhum leilão encontrado.");
        }
    } catch (e) {
        console.log("Erro ao listar leilões:", e.message);
    }
}

async function registrarInteresse() {
    const lid = readline.question("ID do Leilão para acompanhar: ");
    try {
        const payload = { client_id: CLIENT_ID, leilao_id: parseInt(lid) };
        const res = await axios.post(`${GATEWAY_URL}/api/interesses`, payload);
        console.log("Sucesso:", res.data.msg || "Interesse registrado");
    } catch (e) {
        console.log("Erro ao registrar interesse.");
    }
}

async function darLance() {
    const lid = readline.question("ID do Leilão: ");
    const valor = readline.question("Valor do Lance: ");
    
    try {
        const payload = {
            leilao_id: parseInt(lid),
            user_id: CLIENT_ID,
            valor: parseFloat(valor)
        };
        const res = await axios.post(`${GATEWAY_URL}/api/lances`, payload);
        console.log("Resposta do servidor:", res.data);
    } catch (e) {
        if (e.response) {
            console.log(`Erro (${e.response.status}):`, e.response.data);
        } else {
            console.log("Erro de conexão ao dar lance.");
        }
    }
}

async function menu() {
    // Inicia SSE em background
    iniciarSSE();

    while (true) {
        console.log(`\n=== BEM-VINDO ${CLIENT_ID} (Node.js) ===`);
        console.log("1. Listar Leilões");
        console.log("2. Registrar Interesse (Notificações)");
        console.log("3. Dar Lance");
        console.log("4. Sair");
        
        const opt = readline.question("Comando: ");

        if (opt === '1') await listarLeiloes();
        else if (opt === '2') await registrarInteresse();
        else if (opt === '3') await darLance();
        else if (opt === '4') {
            console.log("Saindo...");
            if (eventSource) eventSource.close();
            process.exit(0);
        }
    }
}

// Iniciar
menu();