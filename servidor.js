const amqp = require('amqplib');
const { setTimeout: sleep } = require('timers/promises');

const AMQP_URL = 'amqps://jprewheb:knfohD9_L3rTla2XmdHmfu49_n0moGaQ@jackal.rmq.cloudamqp.com/jprewheb';

async function conectarRabbitMQ(amqpUrl) {
  const connection = await amqp.connect(amqpUrl);
  const channel = await connection.createChannel();
  await channel.assertExchange('bolsa', 'topic', { durable: true });
  return { connection, channel };
}

function publicarMensagem(channel, routingKey, mensagem) {
  channel.publish('bolsa', routingKey, Buffer.from(JSON.stringify(mensagem)), {
    persistent: true,
    contentType: 'application/json'
  });
  console.log(`Mensagem enviada: ${routingKey} - ${JSON.stringify(mensagem)}`);
}

async function simularBolsa() {
  const { connection, channel } = await conectarRabbitMQ(AMQP_URL);

  const acoes = ['PETR4', 'VALE3', 'ITUB4', 'BBDC4', 'ABEV3'];

  try {
    for (let i = 0; i < 20; i++) {
      const acao = acoes[Math.floor(Math.random() * acoes.length)];
      const valor = +(Math.random() * 90 + 10).toFixed(2); 
      const variacao = +(Math.random() * 10 - 5).toFixed(2); 

      const mensagemCotacao = {
        acao,
        valor,
        variacao,
        timestamp: Date.now() / 1000
      };

      const routingKeyCotacao = `bolsa.cotacoes.acoes.${acao.toLowerCase()}`;
      publicarMensagem(channel, routingKeyCotacao, mensagemCotacao);

      if (Math.random() > 0.7) {
        const quantidade = Math.floor(Math.random() * (10000 - 100 + 1)) + 100;
        const tipo = Math.random() > 0.5 ? 'compra' : 'venda';
        const mensagemNegociacao = {
          acao,
          quantidade,
          valor_total: +(quantidade * valor).toFixed(2),
          tipo,
          timestamp: Date.now() / 1000
        };
        const routingKeyNegociacao = `bolsa.negociacoes.${tipo}.${acao.toLowerCase()}`;
        publicarMensagem(channel, routingKeyNegociacao, mensagemNegociacao);
      }

      await sleep(1000);
    }
  } finally {
    try { await connection.close(); } catch (e) { /* ignore */ }
    console.log('Conexão fechada');
  }
}

if (require.main === module) {
  simularBolsa().catch(err => {
    console.error('Erro no producer:', err);
    process.exit(1);
  });
}
