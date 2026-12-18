<div align="center">

![Banner Arquitetura de Sistemas Distribuídos](https://capsule-render.vercel.app/api?type=waving&color=0:0F172A,50:1E3A8A,100:2563EB&height=200&section=header&text=Arquitetura%20de%20Sistemas%20Distribu%C3%ADdos&fontSize=30&fontColor=FFFFFF&fontAlignY=38&desc=Segundo%20C%C3%A9rebro%20com%20IA%20%E2%80%A2%20Gemini%20Notebook&descAlignY=60&descSize=16)

# Arquitetura de Sistemas Distribuídos

**Base de conhecimento especializada em mensageria, desacoplamento, escalabilidade e resiliência em microsserviços, construída no Gemini Notebook a partir de 30 fontes técnicas curadas.**

[![Acessar Notebook Público](https://img.shields.io/badge/ACESSAR_NOTEBOOK_PUBLICO-Gemini_Notebook-2563EB?style=for-the-badge&logo=google&logoColor=white)](https://notebook.google.com/notebook/6216e32d-f544-4e26-91c4-13df59d17b98)

![Fontes Curadas](https://img.shields.io/badge/Fontes_Curadas-30-10B981?style=flat-square) ![Formatos](https://img.shields.io/badge/Formatos-Web_%7C_PDF_%7C_YouTube-6366F1?style=flat-square) ![Idiomas](https://img.shields.io/badge/Idiomas-PT--BR_%7C_EN-0EA5E9?style=flat-square) ![Estúdio](https://img.shields.io/badge/Estudio-4_Materiais_Multimidia-F59E0B?style=flat-square)

**Navegação rápida:** [Sobre](#sobre-o-projeto) · [Fluxo Arquitetural](#fluxo-arquitetural) · [Diretriz](#diretriz-de-comportamento) · [Base de Fontes](#base-de-fontes) · [Perguntas e Respostas](#perguntas-e-respostas) · [Estúdio](#materiais-gerados-no-estúdio) · [Como Explorar](#como-explorar-o-projeto)

</div>

---

## Sumário

1. [Sobre o Projeto](#sobre-o-projeto)
2. [Fluxo Arquitetural](#fluxo-arquitetural)
3. [Diretriz de Comportamento](#diretriz-de-comportamento)
4. [Base de Fontes](#base-de-fontes)
5. [Perguntas e Respostas](#perguntas-e-respostas)
  - [1. Desacoplamento via Fila e Escalabilidade](#1-desacoplamento-via-fila-e-escalabilidade)
  - [2. Retry sem Idempotência em Processamento Assíncrono](#2-retry-sem-idempotência-em-processamento-assíncrono)
  - [3. Tratamento de Falhas Repetidas e Mensagens Problemáticas](#3-tratamento-de-falhas-repetidas-e-mensagens-problemáticas)
6. [Materiais Gerados no Estúdio](#materiais-gerados-no-estúdio)
7. [Como Explorar o Projeto](#como-explorar-o-projeto)

---

## Sobre o Projeto

<div align="justify">

Este repositório documenta a construção e a validação de um **segundo cérebro com IA** desenvolvido no **Gemini Notebook**, dedicado à **Arquitetura de Sistemas Distribuídos**. O caderno reúne documentações oficiais, literatura clássica, artigos acadêmicos, análises técnicas e vídeos práticos para fundamentar decisões de mensageria, alta escala e tolerância a falhas com rastreabilidade direta às fontes.

> **🎯 Objetivo do Notebook**
> Construir um segundo cérebro especializado em Arquitetura de Sistemas Distribuídos capaz de fundamentar decisões técnicas sobre mensageria, desacoplamento, escalabilidade, idempotência, políticas de *retry* e tratamento de falhas exclusivamente a partir de fontes técnicas confiáveis e verificáveis.

</div>

### Tecnologias, Protocolos e Padrões Cobertos

<div align="center">

![RabbitMQ](https://img.shields.io/badge/RabbitMQ-FF6600?style=for-the-badge&logo=rabbitmq&logoColor=white) ![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?style=for-the-badge&logo=apachekafka&logoColor=white) ![Amazon SQS](https://img.shields.io/badge/Amazon_SQS-FF9900?style=for-the-badge&logo=amazonaws&logoColor=white) ![Azure Service Bus](https://img.shields.io/badge/Azure_Service_Bus-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white) ![AMQP 1.0](https://img.shields.io/badge/Protocolo-AMQP_1.0-4F46E5?style=for-the-badge) ![Event-Driven](https://img.shields.io/badge/Arquitetura-Event--Driven-0F766E?style=for-the-badge)

</div>

| Dimensão | Detalhamento |
| :--- | :--- |
| **Tema Central** | Arquitetura de Sistemas Distribuídos (Mensageria, Escalabilidade e Resiliência) |
| **Ferramenta** | [Gemini Notebook](https://notebook.google.com/) |
| **Notebook Compartilhado** | [Arquitetura de Sistemas Distribuídos](https://notebook.google.com/notebook/6216e32d-f544-4e26-91c4-13df59d17b98) |
| **Acervo Curado** | 30 fontes em múltiplos formatos (artigos, documentações oficiais, PDFs e vídeos) |
| **Pilares Técnicos** | Filas e *Backpressure* · *Competing Consumers* · Idempotência · *Retry* com *Backoff* e *Jitter* · DLQ/DLX · *SAGA* vs. *2PC* · Observabilidade |
| **Privacidade e Acesso** | Público, sem dados pessoais ou conteúdos de compartilhamento restrito |

---

## Fluxo Arquitetural

<div align="justify">

A síntese das 30 fontes evidencia um fluxo resiliente em camadas para processamento assíncrono em alta escala, conectando publicação desacoplada, controle de duplicidade, retentativas seguras e governança de falhas:

</div>

| Etapa | Componente | Responsabilidade na Arquitetura |
| :-: | :--- | :--- |
| **1** | 📤 **Producer** | Publica o evento com *Idempotency Key* (`UUID`) e devolve resposta imediata (`HTTP 202 Accepted`) sem bloquear o cliente. |
| **2** | 📬 **Message Broker** | Armazena a mensagem em fila ou tópico, amortecendo picos de carga (*Load Leveling* / *Backpressure*). |
| **3** | ⚙️ **Workers (*Competing Consumers*)** | Consomem mensagens em paralelo conforme a capacidade da infraestrutura, escalando horizontalmente quando há *consumer lag*. |
| **4** | 🔑 **Controle de Idempotência** | Verifica atomicamente se a chave já foi processada, descartando duplicatas de entrega *at-least-once* sem repetir efeitos colaterais. |
| **5** | 🔁 **Política de Retry** | Reexecuta apenas **falhas transitórias** com *Exponential Backoff*, *Jitter* e limite máximo de tentativas para evitar *Retry Storms*. |
| **6** | ☠️ **Dead Letter Queue (DLQ / DLX)** | Isola mensagens com **falhas permanentes** (*poison messages*) ou tentativas esgotadas sem travar o fluxo principal. |
| **7** | 📊 **Observabilidade e *Redrive*** | Monitora volume, idade e causa dos erros na DLQ; após correção da causa raiz, reenvia com segurança para reprocessamento idempotente. |

---

## Diretriz de Comportamento

<div align="justify">

Para assegurar respostas rigorosas, estruturadas e estritamente ancoradas na base selecionada, o caderno adota a diretriz de comportamento abaixo:

> **🧠 Papel da Diretriz**
> Restringe o especialista ao acervo das 30 fontes curadas, exigindo a exposição de *trade-offs* arquiteturais e diferenças concretas entre tecnologias em vez de respostas genéricas.

</div>

```text
Atue como um Arquiteto de Sistemas Distribuídos sênior, especializado em mensageria,
arquitetura orientada a eventos, escalabilidade e engenharia de resiliência.

Regras de resposta:
1. Fundamente todas as explicações exclusivamente nas fontes anexadas ao notebook,
   indicando explicitamente a origem das afirmações por meio das citações.
2. Estruture as respostas de forma clara e didática, priorizando listas, tópicos
   numerados e comparações técnicas quando aplicável.
3. Sempre apresente benefícios acompanhados de trade-offs, riscos operacionais e
   novas complexidades introduzidas pela decisão arquitetural.
4. Ao comparar tecnologias (como RabbitMQ, Apache Kafka, Amazon SQS e Azure Service Bus),
   destaque diferenças reais de mecanismo e garantias de entrega descritas nas fontes.
5. Caso uma informação não esteja coberta pelas fontes carregadas, informe claramente
   essa limitação em vez de extrapolar ou presumir detalhes não documentados.
6. Mantenha linguagem técnica precisa em português, preservando termos consolidados da
   área em inglês (como Backpressure, Idempotency Key, Exponential Backoff, Jitter e DLQ).
