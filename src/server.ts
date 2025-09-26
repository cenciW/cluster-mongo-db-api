import express from "express";
import cors from "cors";
import { PrismaClient } from "./generated/prisma";
import { MongoClient, ReadConcern, ReadPreference } from "mongodb";
import dotenv from "dotenv";

// Carrega variáveis de ambiente do arquivo .env
dotenv.config();

// Connection string com fallback se .env não estiver funcionando
const connectionString =
  process.env.DATABASE_URL ||
  "mongodb://192.168.88.128:27017,192.168.88.128:27018,192.168.88.128:27019/cluster-mongo-db?replicaSet=rs0&retryWrites=true&w=majority&readPreference=primary&serverSelectionTimeoutMS=30000&connectTimeoutMS=10000&heartbeatFrequencyMS=10000&maxIdleTimeMS=30000&directConnection=false";

console.log(
  "🔗 Connection String:",
  connectionString.replace(/\/\/[^:]*:[^@]*@/, "//***:***@")
); // Log sem mostrar credenciais

// 1. Inicializa o Prisma Client
const prisma = new PrismaClient();
const app = express();

// Configurações do MongoDB Client que serão reutilizadas
const mongoClientOptions = {
  // Configurações de failover robustas - ajustadas para cenários com poucos nós
  serverSelectionTimeoutMS: 10000, // Reduzido para 10s - falha mais rápido se nós estiverem down
  connectTimeoutMS: 5000, // Reduzido para 5s para conectar mais rápido ao nó disponível
  socketTimeoutMS: 0, // Sem timeout para operações (usa o padrão)
  heartbeatFrequencyMS: 5000, // 5 segundos entre heartbeats - detecta falhas mais rápido
  maxIdleTimeMS: 30000, // 30 segundos antes de fechar conexões idle
  maxPoolSize: 10,
  minPoolSize: 0, // Permite pool vazio quando nós estão down
  waitQueueTimeoutMS: 3000, // Timeout mais baixo para requisições na fila

  // Configurações de retry
  retryWrites: true,
  retryReads: true,

  // Configurações de leitura e escrita
  readPreference: ReadPreference.PRIMARY, // Sempre usa primary para manter consistência com Prisma
  writeConcern: { w: "majority" as const, j: true, wtimeout: 10000 },
  readConcern: new ReadConcern("majority"),

  // Configurações específicas para replica set
  replicaSet: "rs0",
  directConnection: false, // NUNCA usar directConnection com replica set

  // Configurações de monitoramento - mais agressivas
  monitorCommands: true,

  // Configuração de topologia - ajuda com problemas de eleição
  localThresholdMS: 15, // Preferência mais baixa para nós locais
};

// Cliente MongoDB - será recriado quando necessário
let mongoClient = new MongoClient(connectionString, mongoClientOptions);
let isConnected = false;

async function initializeConnection() {
  try {
    await mongoClient.connect();
    isConnected = true;
    console.log("✅ Conectado ao cluster MongoDB");
  } catch (error) {
    console.error("❌ Erro ao conectar ao MongoDB:", error);
    isConnected = false;
    // Não termina o processo - continua tentando nas requisições
  }
}

// Função robusta para garantir conexão - recria cliente se necessário
async function ensureConnection() {
  if (!isConnected) {
    try {
      console.log("🔄 Tentando reconectar ao MongoDB...");
      
      // Tenta conectar com o cliente atual primeiro
      try {
        await mongoClient.connect();
        isConnected = true;
        console.log("✅ Reconectado ao cluster MongoDB");
        return;
      } catch (connectError) {
        console.log("⚠️ Cliente atual falhou, criando novo cliente...");
        
        // Se falhar, fecha o cliente atual (ignorando erros) e cria um novo
        try {
          await mongoClient.close();
        } catch (e) {
          // Ignora erro de fechamento - cliente pode já estar fechado
        }
        
        // Aguarda um pouco antes de tentar novamente
        await new Promise((resolve) => setTimeout(resolve, 2000));
        
        // Cria novo cliente
        mongoClient = new MongoClient(connectionString, mongoClientOptions);
        
        // Tenta conectar com timeout mais baixo
        const connectPromise = mongoClient.connect();
        const timeoutPromise = new Promise((_, reject) => 
          setTimeout(() => reject(new Error('Timeout na conexão')), 15000)
        );
        
        await Promise.race([connectPromise, timeoutPromise]);
        isConnected = true;
        console.log("✅ Novo cliente conectado ao cluster MongoDB");
      }
    } catch (error: any) {
      console.error("❌ Erro na reconexão:", error.message);
      isConnected = false;
      throw error;
    }
  }
}

// Chama a inicialização (mas não bloqueia o startup)
initializeConnection();

// 2. Habilita Middlewares
app.use(cors()); // Permite requisições de outras origens (ex: seu dashboard)
app.use(express.json()); // Permite que o servidor entenda JSON

// Função auxiliar para retry de operações do Prisma
async function executeWithRetry<T>(
  operation: () => Promise<T>,
  maxRetries = 3
): Promise<T> {
  for (let attempt = 1; attempt <= maxRetries; attempt++) {
    try {
      return await operation();
    } catch (error: any) {
      console.warn(`Tentativa ${attempt} falhou:`, error.message);

      if (attempt === maxRetries) {
        throw error;
      }

      // Aguarda antes de tentar novamente (backoff exponencial)
      await new Promise((resolve) =>
        setTimeout(resolve, Math.pow(2, attempt) * 1000)
      );
    }
  }
  throw new Error("Máximo de tentativas excedido");
}

// 3. Define o Endpoint de Monitoramento do Cluster
app.get("/api/cluster-status", async (_req, res) => {
  let retryCount = 0;
  const maxRetries = 3;

  while (retryCount < maxRetries) {
    try {
      // Garante que temos uma conexão válida
      await ensureConnection();

      const adminDb = mongoClient.db("admin");

      // Configura timeout menor para cada comando individual
      const status = (await Promise.race([
        adminDb.command({ replSetGetStatus: 1 }),
        new Promise((_, reject) =>
          setTimeout(() => reject(new Error("Timeout na consulta")), 10000)
        ),
      ])) as any;

      if (status && status.members) {
        const cleanedStatus = status.members.map((member: any) => ({
          name: member.name,
          state: member.stateStr,
          health: member.health === 1 ? "UP" : "DOWN",
          uptime: member.uptime || 0,
          isPrimary: member.stateStr === "PRIMARY",
          isSecondary: member.stateStr === "SECONDARY",
          lastHeartbeat: member.lastHeartbeat,
        }));

        const primaryMember = cleanedStatus.find((m: any) => m.isPrimary);
        const secondaryMembers = cleanedStatus.filter(
          (m: any) => m.isSecondary
        );

        res.json({
          status: "OK",
          members: cleanedStatus,
          setName: status.set || "rs0",
          setVersion: status.version,
          primaryMember: primaryMember?.name || "NONE",
          secondaryCount: secondaryMembers.length,
          totalMembers: cleanedStatus.length,
          timestamp: new Date().toISOString(),
        });

        return; // Sucesso - sai da função
      } else {
        throw new Error("Resposta inválida do replSetGetStatus");
      }
    } catch (error: any) {
      console.error(`❌ Tentativa ${retryCount + 1} falhou:`, error.message);

      // Reset da conexão em caso de erro
      isConnected = false;

      retryCount++;

      // Se não é a última tentativa, aguarda antes de tentar novamente
      if (retryCount < maxRetries) {
        const waitTime = 2000 + retryCount * 1000; // 2s, 3s, 4s
        console.log(
          `⏳ Aguardando ${waitTime / 1000}s antes da próxima tentativa...`
        );
        await new Promise((resolve) => setTimeout(resolve, waitTime));
      }
    }
  }

  // Se chegou aqui, todas as tentativas falharam
  console.log("❌ Falha após todas as tentativas");

  res.status(503).json({
    status: "ERROR",
    error: "Cluster temporariamente indisponível",
    details:
      "Falha ao conectar após múltiplas tentativas. Possível problema: cluster em eleição, nós down, ou problemas de rede",
    suggestions: [
      "Verifique se pelo menos 2 nós do MongoDB estão rodando na VM",
      "Aguarde alguns segundos para possível eleição de primário",
      "Verifique a conectividade de rede com 192.168.88.128",
    ],
    attempts: retryCount,
    timestamp: new Date().toISOString(),
  });
});

// Rota para verificar conectividade individual dos nós
app.get("/api/nodes-health", async (_req, res) => {
  const nodes = [
    {
      name: "mongo1",
      url: "mongodb://192.168.88.128:27017/admin?directConnection=true",
    },
    {
      name: "mongo2",
      url: "mongodb://192.168.88.128:27018/admin?directConnection=true",
    },
    {
      name: "mongo3",
      url: "mongodb://192.168.88.128:27019/admin?directConnection=true",
    },
  ];

  const results = await Promise.allSettled(
    nodes.map(async (node) => {
      const client = new MongoClient(node.url, {
        serverSelectionTimeoutMS: 3000,
      });
      try {
        await client.connect();
        await client.db("admin").command({ ping: 1 });
        await client.close();
        return {
          name: node.name,
          status: "UP",
          port: node.url.match(/:(\d+)/)?.[1],
        };
      } catch (error: any) {
        return {
          name: node.name,
          status: "DOWN",
          port: node.url.match(/:(\d+)/)?.[1],
          error: error.message,
        };
      }
    })
  );

  const nodeStatus = results.map((result) =>
    result.status === "fulfilled" ? result.value : result.reason
  );

  res.json(nodeStatus);
});

// ===== ROTAS CRUD PARA LOGS COM RETRY =====

// CREATE - Criar um novo log (com retry)
app.post("/api/logs", async (req, res) => {
  try {
    // Garante que há conexão antes de usar o Prisma
    await ensureConnection();

    const { message, level, source, metadata } = req.body;

    if (!message || !level) {
      return res
        .status(400)
        .json({ error: "Message e level são obrigatórios" });
    }

    const newLog = await executeWithRetry(() =>
      prisma.log.create({
        data: {
          message,
          level,
          source,
          metadata,
        },
      })
    );

    res.status(201).json(newLog);
  } catch (error: any) {
    console.error("Erro ao criar log:", error.message);
    isConnected = false; // Reset conexão em caso de erro
    res.status(500).json({
      error: "Erro interno do servidor",
      details: error.message.includes("connect")
        ? "Problema de conectividade com o banco - tentando reconectar"
        : "Erro na operação",
    });
  }
});

// READ - Buscar todos os logs (com paginação e retry)
app.get("/api/logs", async (req, res) => {
  try {
    // Garante que há conexão antes de usar o Prisma
    await ensureConnection();

    const page = parseInt(req.query.page as string) || 1;
    const limit = parseInt(req.query.limit as string) || 10;
    const level = req.query.level as string;
    const skip = (page - 1) * limit;

    const where = level ? { level } : {};

    const [logs, total] = await Promise.all([
      executeWithRetry(() =>
        prisma.log.findMany({
          where,
          orderBy: { createdAt: "desc" },
          skip,
          take: limit,
        })
      ),
      executeWithRetry(() => prisma.log.count({ where })),
    ]);

    res.json({
      data: logs,
      pagination: {
        page,
        limit,
        total,
        pages: Math.ceil(total / limit),
      },
    });
  } catch (error: any) {
    console.error("Erro ao buscar logs:", error.message);
    isConnected = false; // Reset conexão em caso de erro
    res.status(500).json({
      error: "Erro interno do servidor",
      details: error.message.includes("connect")
        ? "Problema de conectividade com o banco - tentando reconectar"
        : "Erro na consulta",
    });
  }
});

// READ - Buscar um log específico por ID (com retry)
app.get("/api/logs/:id", async (req, res) => {
  try {
    const { id } = req.params;

    const log = await executeWithRetry(() =>
      prisma.log.findUnique({
        where: { id },
      })
    );

    if (!log) {
      return res.status(404).json({ error: "Log não encontrado" });
    }

    res.json(log);
  } catch (error: any) {
    console.error("Erro ao buscar log:", error.message);
    res.status(500).json({
      error: "Erro interno do servidor",
      details: error.message.includes("connect")
        ? "Problema de conectividade com o banco"
        : "Erro na consulta",
    });
  }
});

// UPDATE - Atualizar um log (com retry)
app.put("/api/logs/:id", async (req, res) => {
  try {
    const { id } = req.params;
    const { message, level, source, metadata } = req.body;

    const updatedLog = await executeWithRetry(() =>
      prisma.log.update({
        where: { id },
        data: {
          message,
          level,
          source,
          metadata,
        },
      })
    );

    res.json(updatedLog);
  } catch (error: any) {
    if (
      error &&
      typeof error === "object" &&
      "code" in error &&
      error.code === "P2025"
    ) {
      return res.status(404).json({ error: "Log não encontrado" });
    }
    console.error("Erro ao atualizar log:", error.message);
    res.status(500).json({
      error: "Erro interno do servidor",
      details: error.message.includes("connect")
        ? "Problema de conectividade com o banco"
        : "Erro na operação",
    });
  }
});

// DELETE - Deletar um log (com retry)
app.delete("/api/logs/:id", async (req, res) => {
  try {
    const { id } = req.params;

    await executeWithRetry(() =>
      prisma.log.delete({
        where: { id },
      })
    );

    res.status(204).send();
  } catch (error: any) {
    if (
      error &&
      typeof error === "object" &&
      "code" in error &&
      error.code === "P2025"
    ) {
      return res.status(404).json({ error: "Log não encontrado" });
    }
    console.error("Erro ao deletar log:", error.message);
    res.status(500).json({
      error: "Erro interno do servidor",
      details: error.message.includes("connect")
        ? "Problema de conectividade com o banco"
        : "Erro na operação",
    });
  }
});

// DELETE - Deletar todos os logs (com retry)
app.delete("/api/logs", async (req, res) => {
  try {
    const result = await executeWithRetry(() => prisma.log.deleteMany({}));
    res.json({ message: `${result.count} logs deletados` });
  } catch (error: any) {
    console.error("Erro ao deletar logs:", error.message);
    res.status(500).json({
      error: "Erro interno do servidor",
      details: error.message.includes("connect")
        ? "Problema de conectividade com o banco"
        : "Erro na operação",
    });
  }
});

// 4. Inicia o Servidor
const PORT = process.env.PORT || 3333;
app.listen(PORT, () => {
  console.log(`🚀 Servidor rodando na porta ${PORT}`);
});
