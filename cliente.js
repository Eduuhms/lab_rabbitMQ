const amqp = require('amqplib');
const { setTimeout: sleep } = require('timers/promises');

const AMQP_URL = 'amqps://jprewheb:knfohD9_L3rTla2XmdHmfu49_n0moGaQ@jackal.rmq.cloudamqp.com/jprewheb';

async function conectarRabbitMQ(amqpUrl, queueName, bindingKey) {
  const connection = await amqp.connect(amqpUrl);
  const channel = await connection.createChannel();
  await channel.assertExchange('bolsa', 'topic', { durable: true });
  await channel.assertQueue(queueName, { durable: true });
  await channel.bindQueue(queueName, 'bolsa', bindingKey);
  return { connection, channel };
}

async function processarMensagem(channel, msg) {
  try {
    const mensagem = JSON.parse(msg.content.toString());
    const routingKey = msg.fields.routingKey;

    console.log(`\nRecebida mensagem com routing key: ${routingKey}`);
    console.log(`Conteúdo: ${JSON.stringify(mensagem)}`);

    console.log('Processando mensagem...');
    await sleep(500);

    if (routingKey.includes('cotacoes')) {
      const acao = mensagem.acao;
      const valor = mensagem.valor;
      const variacao = mensagem.variacao;
      console.log(`Cotação de ${acao}: R$ ${valor} (variação: ${variacao}%)`);
      if (variacao > 2) {
        console.log(`ALERTA: ${acao} em alta expressiva!`);
      } else if (variacao < -2) {
        console.log(`ALERTA: ${acao} em queda expressiva!`);
      }
    } else if (routingKey.includes('negociacoes')) {
      const acao = mensagem.acao;
      const quantidade = mensagem.quantidade;
      const valor_total = mensagem.valor_total;
      const tipo = mensagem.tipo;
      console.log(`Negociação de ${acao}: ${tipo} de ${quantidade} ações por R$ ${valor_total.toFixed(2)}`);
    }

    channel.ack(msg);
    console.log('Mensagem processada com sucesso!');
  } catch (e) {
    console.error('Erro ao processar mensagem:', e);
    try { channel.nack(msg, false, false); } catch (err) { /* ignore */ }
  }
}

async function iniciarConsumer(tipo_consumer) {
  let queueName;
  let bindingKey;

  if (tipo_consumer === 'cotacoes') {
    queueName = 'cotacoes';
    bindingKey = 'bolsa.cotacoes.#';
    console.log('Iniciando consumer de COTAÇÕES...');
  } else if (tipo_consumer === 'negociacoes') {
    queueName = 'negociacoes';
    bindingKey = 'bolsa.negociacoes.#';
    console.log('Iniciando consumer de NEGOCIAÇÕES...');
  } else {
    throw new Error(`Tipo de consumer inválido: ${tipo_consumer}`);
  }

  const { connection, channel } = await conectarRabbitMQ(AMQP_URL, queueName, bindingKey);
  channel.prefetch(1);

  console.log(`Consumer ${tipo_consumer} aguardando mensagens...`);

  await channel.consume(queueName, (msg) => {
    if (msg !== null) processarMensagem(channel, msg);
  }, { noAck: false });

  process.on('SIGINT', async () => {
    console.log('\nConsumer interrompido pelo usuário');
    try { await channel.close(); } catch (e) { /* ignore */ }
    try { await connection.close(); } catch (e) { /* ignore */ }
    process.exit(0);
  });
}

if (require.main === module) {
  const tipo = process.argv[2] || 'cotacoes';
  iniciarConsumer(tipo).catch(err => {
    console.error('Erro no consumer:', err);
    process.exit(1);
  });
}
