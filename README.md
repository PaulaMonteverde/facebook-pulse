# FacebookPulse — Projeto 2 · Kafka Streams + Web

Monitoramento de publicações de uma Página do Facebook com análise de eventos,
estado persistente do Kafka Streams e painel Web em português. Java 17+, Maven e Docker Compose.

## Executar a demonstração

```bash
cp .env.example .env
# mantenha FACEBOOK_MODE=mock para demonstrar sem credenciais
# se já existir .env, edite-o em vez de sobrescrever suas configurações
docker compose up -d
mvn test
mvn compile exec:java
```

Abra **http://localhost:8080**. O painel consulta `/api/events` a cada 2 segundos,
mostra o estado do Streams, filtros por situação e as evidências de cada detecção.
`WEB_PORT` altera a porta. O servidor escuta apenas na interface local.
As dependências são baixadas pelo Maven na primeira execução.

O primeiro ciclo mock gera palavras monitoradas, alto engajamento, tendência e
concentração de posts. Após 30 segundos, o segundo ciclo gera crescimento rápido,
post viral e sobreposição de intervalos de crescimento. São cinco posts distintos;
atualizações não contam como novos posts. O mock é sintético e não acessa o Facebook.

O Java lê `.env` automaticamente; variáveis do sistema têm prioridade.
Ctrl+C encerra a aplicação; `docker compose stop` para o broker.
Os scripts `bash run.sh` e `./run.ps1` também iniciam a aplicação.

## Requisitos e regras do Projeto 2

| Requisito | Implementação | Critério padrão |
| --- | --- | --- |
| Evento composto da etapa 1 | `TRENDING_TOPIC` | 5 posts distintos com a mesma palavra em 10 min, cooldown de 10 min |
| Nova situação 1 | `VIRAL_POST` | crescimento rápido e alto engajamento na mesma observação, correlacionados por join |
| Nova situação 2 | `PAGE_ACTIVITY_BURST` | 5 posts distintos da mesma página em janela fixa de 10 min |
| Nova situação 3 e Allen | `OVERLAPPING_GROWTH` | dois posts da mesma página com intervalos de crescimento na relação estrita overlaps |
| Operações stateless | `filter`, `map`, `mapValues`, `flatMap`, `selectKey` | validação, normalização e criação dos eventos |
| Operações stateful | `aggregate`, `join`, `TimeWindows`, `JoinWindows` | estado por post, palavra, página e janelas |
| Arquitetura Web | servidor HTTP Java + HTML/CSS/JS | painel local com atualização automática |

As regras simples da etapa 1 também foram migradas: `KEYWORD_DETECTED`,
`HIGH_ENGAGEMENT` (reações ≥ 500 ou comentários ≥ 100) e `RAPID_GROWTH`
(aumento ≥ 50 comentários entre observações consecutivas em até 10 minutos).
Os consumidores antigos permanecem como referência, mas não são iniciados pela aplicação.

### Álgebra de Allen

Cada crescimento qualificado produz um intervalo `[observação anterior, observação atual]`.
A regra usa explicitamente a relação **overlaps**, com três desigualdades estritas:

```text
início A < início B < fim A < fim B
A: |----------------|
B:       |----------------|
```

Um self-join por página encontra candidatos dentro da janela de crescimento.
O predicado `PulseTopology.overlaps` confirma a relação e exclui o mesmo post.
Intervalos iguais, contidos, apenas encostados (meets) e de páginas diferentes
não atendem à regra. O alerta inclui os dois posts e as quatro extremidades.
A observação do crescimento é discreta: o intervalo não afirma que os comentários
chegaram a uma taxa constante entre consultas.

### Arquitetura

```text
Facebook Graph API / Mock
         ↓ FacebookProducer
    facebook.posts
         ↓ PulseTopology (Kafka Streams)
    facebook.alerts + facebook.trends
         ↓ OutputConsumer (read_committed)
    console + projeção local dos 200 eventos mais recentes
         ↓ GET /api/events
    painel Web
```

A aplicação cria os três tópicos antes de iniciar. A chave de processamento de posts
inclui página e post; Streams reparticiona por palavra ou página conforme necessário.
O estado dos agregados e joins usa stores locais e changelogs do Kafka.
`STREAMS_APPLICATION_ID` identifica a aplicação e seus offsets; mantenha-o para
restaurar o processamento. `STREAMS_STATE_DIR` define o diretório local do estado.
O cache dos stores fica desabilitado para preservar cada observação intermediária.
O Streams usa `exactly_once_v2` e o consumidor do painel lê apenas transações confirmadas.

As janelas usam **observadoEm** como tempo do evento. A tendência mantém uma janela
móvel por palavra com posts distintos, sem renovar o instante da primeira ocorrência
a cada snapshot repetido. A expiração é acionada pela chegada de novos eventos.
O cooldown é persistido no agregado. Já a concentração por página usa janelas fixas
alinhadas ao epoch, em intervalos `[início, fim)`, e emite uma vez por janela.
Os joins e a janela fixa usam grace zero: dados atrasados além de sua janela podem
ser descartados. Crescimento ignora observações repetidas ou anteriores ao último snapshot.

Os limiares existentes do `.env` são reutilizados: `TREND_MIN_POSTS` e
`TREND_WINDOW_MINUTES` também controlam a concentração por página;
`RAPID_GROWTH_WINDOW_MINUTES` limita os intervalos de crescimento e os joins.

## Testes e roteiro de apresentação

`mvn test` executa os testes da integração Facebook simulada, da topologia real com
`TopologyTestDriver` e do servidor HTTP. Não exige broker nem token. Os testes
cobrem contagem distinta, expiração, cooldown, joins, timestamps atrasados, isolamento
por página, overlaps e rejeição de meets, além do histórico limitado do painel.

1. Inicie o Kafka e a aplicação em mock; abra o painel.
2. Mostre a tendência formada por cinco publicações e a concentração por página.
3. Aguarde o segundo ciclo e filtre por Post viral e Crescimentos sobrepostos.
4. Abra “Ver evidências” e explique as extremidades dos intervalos de Allen.
5. Mostre `PulseTopology.java` para identificar filters, maps, agregações e joins.

O mock volta ao ciclo inicial quando a aplicação reinicia. Para uma nova demonstração
com estado independente, use outro `STREAMS_APPLICATION_ID`; eventos antigos continuam
nos tópicos e podem reaparecer no painel durante a leitura inicial.

## Conectar a Página real

Edite `.env`:

```env
FACEBOOK_MODE=graph
FACEBOOK_PAGE_ID=ID_NUMERICO_DA_PAGINA
FACEBOOK_PAGE_ACCESS_TOKEN=TOKEN_DE_ACESSO_DA_PAGINA
FACEBOOK_GRAPH_VERSION=v24.0
FACEBOOK_POLL_SECONDS=30
```

Use uma versão da Graph API suportada pela sua aplicação; v24.0 é o valor inicial configurável.
O token deve ser de **Página**, não o App Secret. Não publique `.env` nem envie tokens em prints.
A integração consulta `/{page-id}/posts` via HTTPS e envia o token no cabeçalho Authorization.
Solicita id, message, created_time, permalink_url e resumos de reações/comentários.

Você precisa de uma aplicação no Meta for Developers, acesso à Página e permissões adequadas.
Em geral o fluxo envolve `pages_show_list` para listar Páginas e `pages_read_engagement` para
ler o conteúdo da Página; leitura de conteúdo de usuários pode exigir `pages_read_user_content`.
Disponibilidade, acesso padrão/avançado, revisão e verificação dependem do aplicativo e dos dados.
Criar a Página não garante que o token possa ler todos esses campos.

Obtenha o token e ID com as ferramentas oficiais da Meta e o fluxo `/me/accounts`.
Não precisa colocar senha do Facebook no projeto. Se o token expirar, substitua-o no `.env`.
O projeto não cria a aplicação Meta, não obtém token automaticamente e não faz renovação automática.

Referências oficiais:
- https://developers.facebook.com/docs/pages-api/getting-started/
- https://developers.facebook.com/docs/graph-api/reference/page/posts/
- https://developers.facebook.com/docs/graph-api/reference/post/
- https://www.postman.com/meta/facebook/request/bqfxwbp/get-access-tokens-of-pages-you-manage

## Limitações

- O Graph Client consulta apenas a primeira página dos últimos `FACEBOOK_LIMIT` posts
  (máximo 100), sem histórico completo nem scraping.
- Snapshots são republicados a cada consulta. Palavras e alto engajamento podem
  emitir novamente; exactly-once do Streams não deduplica eventos enviados novamente pelo produtor.
- O crescimento compara observações consecutivas, sem somar todo o crescimento na janela.
- JSON inválido na entrada interrompe o Streams; não há fila de mensagens inválidas nesta versão.
- O painel reconstrói sua projeção lendo os tópicos desde o início com grupo próprio;
  apresenta os últimos 200 eventos recebidos, não um banco de dados histórico.
- Agregados por post e palavra permanecem no estado local; para grandes volumes,
  planeje expiração de chaves inativas, retenção e paginação do histórico.
- O broker de demonstração não possui volume persistente; recriá-lo pode apagar eventos.
  Não reutilize estado local antigo com um broker vazio; use novo application ID/diretório.
- Acesso real depende do token autorizado da Página. Os testes automatizados usam dados simulados.

Referência técnica: [DSL do Kafka Streams](https://kafka.apache.org/documentation/streams/developer-guide/dsl-api/).

## Validação realizada

15 testes passaram (4 do cliente Facebook, 10 da topologia e 1 do servidor HTTP),
com Java 21 e compilação configurada para Java 17. O fluxo com broker Kafka local e
produtor mock confirmou os sete tipos de evento na API, com Streams em RUNNING.
A sintaxe do JavaScript foi verificada com Node; a aparência do painel ainda precisa
de conferência em navegador, indisponível no ambiente de execução.
