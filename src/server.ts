import express from 'express'
import http from 'http'
import {Server, Socket} from 'socket.io'
import amqp from 'amqplib'
import cors from 'cors'

const app = express()
app.use(cors())

const server = http.createServer(app)

const io = new Server(server, {
    cors:{
        origin: "http://localhost:5173",
        methods: ["GET", "POST"]
    }
})

const activeConversations = new Set<string>()

const RABBIT_URL = "amqp://user:password@localhost:5672"
const QUEUE_NAME = 'notify_admin'

async function startServer(){
    const connection = await amqp.connect(RABBIT_URL)
    const channel = await connection.createChannel()
    await channel.assertQueue(QUEUE_NAME, {durable: true})

    console.log(`Conectado ao RabbitMQ`)

    io.on('connection', (socket: Socket)=>{
        console.log(`Usuário conectado: ${socket.id}`)

        socket.on('send_message', (data: {message: string, user: string})=>{
            if(!activeConversations.has(socket.id)){
                console.log("Primeira mensagem detectada! enviamos para a fila...")

                const notificationPayload = {
                    type: 'FIRST_MESSAGE',
                    user: data.user,
                    socketId: socket.id,
                    content: data.message,
                    timeStamp: new Date()
                }

                channel.sendToQueue(QUEUE_NAME, Buffer.from(JSON.stringify(notificationPayload)))

                activeConversations.add(socket.id)
            }

            io.emit('receive_message', data)
        })

        socket.on('disconect', ()=>{
            activeConversations.delete(socket.id)
            console.log('Usuário desconectado')
        })
    })

    channel.consume(QUEUE_NAME, (msg)=>{
        if(msg !== null){
            const content = JSON.parse(msg.content.toString())

            console.log('------------------------------------------------');
            console.log('📧 [WORKER SIMULADO] Enviando E-mail/WhatsApp...');
            console.log(`Para: Admin`);
            console.log(`Motivo: Nova conversa iniciada por ${content.user}`);
            console.log(`Mensagem: "${content.content}"`);
            console.log('------------------------------------------------');

            setTimeout(()=>{
                console.log("Notificação enviada com sucesso!")
                channel.ack(msg)
            },2000)
        }
    })

    server.listen(3001, ()=>{
        console.log('🚀 Server rodando na porta 3001');
    })
}

startServer().catch(console.error)