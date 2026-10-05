# FacebookPulse — Java + Apache Kafka

Projeto acadêmico que observa publicações de uma Página administrada por você.
Java 17 ou superior, Maven 3.9 e Docker com Compose são necessários.
Não usa perfil pessoal, grupos, scraping ou busca em todas as Páginas públicas.

## Testar sem token (mock)

1. Extraia o ZIP e abra um terminal na pasta `facebook-pulse`.
2. Copie `.env.example` para `.env` (Linux: `cp .env.example .env`; PowerShell: `Copy-Item .env.example .env`).
3. Deixe `FACEBOOK_MODE=mock`.
4. Execute `docker compose up -d` e confira `docker compose ps`.
5. Execute `mvn test` e depois `mvn compile exec:java`.

Também pode iniciar com `bash run.sh` no Linux/macOS ou `./run.ps1` no PowerShell.
O Java lê `.env` automaticamente; variáveis do sistema têm prioridade.
Espere o Kafka iniciar. Em caso de conexão recusada, confira `docker compose logs kafka`.

O mock publica cinco posts distintos com OpenAI, incluindo um com 650 reações.
Na segunda consulta, o primeiro post ganha 70 comentários. Os logs devem mostrar
KEYWORD_DETECTED, HIGH_ENGAGEMENT, RAPID_GROWTH e TRENDING_TOPIC.
Cada consumidor tem grupo próprio para receber os mesmos posts.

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

## Arquitetura e regras

Página → FacebookProducer → facebook.posts → consumidores.
KeywordConsumer: palavra no texto → facebook.alerts (KEYWORD_DETECTED).
EngagementConsumer: reações ≥ 500 OU comentários ≥ 100 → facebook.alerts (HIGH_ENGAGEMENT).
GrowthConsumer: aumento de pelo menos 50 comentários entre duas observações em até 10 minutos
→ facebook.alerts (RAPID_GROWTH).
TrendDetectorConsumer: pelo menos 5 posts distintos com uma palavra, observados em 10 minutos
→ facebook.trends (TRENDING_TOPIC). Atualizações do mesmo post não aumentam a contagem na janela.
OutputConsumer lê alertas e tendências e imprime o JSON.

Todos os limiares são configuráveis no `.env`. As reações substituem o score do Reddit.
O estado é mantido em memória e reconstruído conforme os eventos forem consumidos.
As janelas usam o instante da observação, não necessariamente o instante da publicação.
O broker desta demonstração usa uma partição por tópico para a agregação global de tendências.
Não aumente partições sem adaptar esse processamento.

## Teste real controlado

Publique na sua Página cinco posts distintos contendo uma palavra monitorada (por exemplo OpenAI).
Inicie em modo graph: deve surgir KEYWORD_DETECTED e, ao ler os cinco posts, TRENDING_TOPIC.
Para alto engajamento, reduza temporariamente os limiares para valores demonstráveis.
Para crescimento, defina RAPID_GROWTH_COMMENTS=1, aguarde uma observação e depois adicione um comentário.
Os valores originais não exigem criar centenas de interações: o mock demonstra esses cenários.

## Limitações e erros

- Consulta apenas a primeira página dos últimos FACEBOOK_LIMIT posts (máximo 100); posts antigos
  fora desse lote não são acompanhados. Não é um coletor histórico completo.
- Republica snapshots a cada consulta para acompanhar alterações. Alertas de palavras e engajamento
  podem se repetir. A tendência tem cooldown configurável; entrega não é exatamente uma vez.
- O crescimento compara observações consecutivas, não soma todo o crescimento em uma janela.
- Contagens ausentes são reportadas como erro, não como zero.
- HTTP 401/erro 190: token inválido/expirado. Erros 10/200: conferir permissões e acesso.
- HTTP 429/erros 4/17: aumentar intervalo de consulta. O polling retenta no próximo ciclo.
- Os testes automatizados usam respostas simuladas; acesso real exige seu token autorizado.

Ctrl+C encerra a aplicação. `docker compose down` encerra o broker.
O broker não possui volume persistente nesta versão; recriá-lo pode apagar os eventos.

## Validação desta entrega

Compilação em Java 17 e quatro testes de parsing, dados ausentes, mock e validação de credenciais passaram.
Os containers Kafka e a API real não foram executados neste ambiente.
