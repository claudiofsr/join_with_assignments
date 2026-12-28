# join_with_assignments

Pareia a escrituração da **EFD Contribuições** com os **documentos fiscais** (NF-e/CT-e), apura a
base de cálculo dos créditos de PIS/PASEP e COFINS e aponta as glosas, com o fundamento legal
de cada uma.

> As glosas são indícios automáticos para apoiar a auditoria. Cada uma deve ser conferida nos
> documentos e na escrituração antes de constar em Despacho Decisório ou Informação Fiscal.

## Instalação

```bash
git clone https://github.com/claudiofsr/join_with_assignments.git
cd join_with_assignments
cargo install --path .
```

## Uso

```bash
join-with-assignments -1 efd.csv -2 docs.csv                          # gera a planilha XLSX
join-with-assignments -1 efd.csv -2 docs.csv -s 202401 -f 202412 -c -p  # também CSV e Parquet
join-with-assignments -X                                              # exemplos completos
```

### Argumentos

| Opção                           | Significado                                                          | Padrão         |
| ------------------------------- | -------------------------------------------------------------------- | -------------- |
| `-1`, `--file1`                 | CSV da EFD Contribuições                                             | obrigatório    |
| `-2`, `--file2`                 | CSV dos documentos fiscais                                           | obrigatório    |
| `-a`, `--delimiter-input-1`     | delimitador da EFD (`DELIMITER_INPUT_1`)                             | `\|`           |
| `-b`, `--delimiter-input-2`     | delimitador dos documentos (`DELIMITER_INPUT_2`)                     | `;`            |
| `-d`, `--delimiter-output`      | delimitador dos CSV gerados (`DELIMITER_OUTPUT`)                     | `;`            |
| `-s`, `--date-start`            | Período de Apuração inicial (`aaaamm`)                               | o menor da EFD |
| `-f`, `--date-final`            | Período de Apuração final (`aaaamm`)                                 | o maior da EFD |
| `-e`, `--excluir-saidas`        | oculta as saídas (CST 01 a 49) na aba de itens                       | não            |
| `-o`, `--operacoes-de-creditos` | exibe só as entradas com crédito (CST 50 a 66); prevalece sobre `-e` | não            |
| `-k`, `--keep-null-columns`     | mantém as colunas inteiramente vazias                                | não            |
| `-c`, `--print-csv`             | gera CSV                                                             | não            |
| `-x`, `--no-xlsx`               | não gera a planilha Excel                                            | não            |
| `-p`, `--print-parquet`         | gera Parquet                                                         | não            |
| `-m`, `--memory-mode`           | `constant`, `low` ou `memory`                                        | `low`          |
| `-q`, `--quiet`                 | não exibe a configuração em uso                                      | não            |
| `-X`, `--exemplos`              | exibe exemplos e encerra                                             |                |

As opções sem valor são ativadas apenas pela presença (`-c`); `-c true` não é aceito.

**Configuração salva.** Somente os delimitadores e `-m` são reaproveitados entre execuções, em
`~/.config/join-with-assignments/default-config.toml`. Arquivos, período e demais opções valem
apenas para a execução atual, para que os dados de uma auditoria não afetem a seguinte. Os
filtros `-e` e `-o` mudam só a exibição: a apuração considera todos os lançamentos.

## Entradas e saídas

As duas entradas são CSV com cabeçalho; os nomes e tipos de coluna esperados estão em
`src/esquema/columns.rs`. Datas: `aaaa-mm-dd` na EFD e `dd/mm/aaaa` nos documentos fiscais.
Os textos vazios, `<N/D>` e `*DIVERSOS*` são tratados como nulos.

Os arquivos são gravados no diretório atual, substituindo os de mesmo nome:

| Arquivo                                                  | Conteúdo                                                          |
| -------------------------------------------------------- | ----------------------------------------------------------------- |
| `EFD Contribuicoes x Documentos Fiscais.xlsx`            | abas Itens de Docs Fiscais, EFD (original) e EFD (após auditoria) |
| `df_itens_de_docs_fiscais_result.{csv,parquet}`          | itens pareados e glosas                                           |
| `df_consolidacao_natureza_da_bcalc.{csv,parquet}`        | apuração conforme declarada                                       |
| `df_consolidacao_natureza_da_bcalc_result.{csv,parquet}` | apuração após auditoria                                           |
| `dataframe_situacao06a.txt`, `dataframe_situacao06b.txt` | documentos usados em mais de um período                           |

## Situações de glosa

| Nº  | Situação                                                                           |
| --- | ---------------------------------------------------------------------------------- |
| 01  | Documento fiscal cancelado                                                         |
| 02  | Crédito extemporâneo (documento fora do período)                                   |
| 03  | Aquisição com alíquota zero, comprovada por NCM (e descrição) no documento pareado |
| 04  | Frete pago pelo fornecedor somado à base                                           |
| 05  | ICMS, ICMS-ST e IPI na base (implementada, **desativada** em `glosar_bc`)          |
| 06  | Mesmo documento usado em mais de um Período de Apuração                            |
| 07  | Revenda de bens de tributação monofásica                                           |
| 08  | Frete entre estabelecimentos lançado como frete sobre vendas                       |
| 09  | Propaganda, publicidade e marketing                                                |
| 10  | Anulação, amostras, brindes e retorno de vasilhame                                 |
| 11  | Gastos para viabilizar a mão de obra                                               |
| 12  | Documento fiscal inexistente (a lista no código traz apenas chaves fictícias)      |
| 13  | Participante é o próprio contribuinte                                              |
| 14  | Revenda de bens sujeitos à substituição tributária                                 |
| 15  | Transferência entre estabelecimentos                                               |
| 16  | Entrada sem aquisição onerosa (CFOP)                                               |
| 17  | Aquisição de pessoa física                                                         |
| 18  | Revenda reclassificada para CST 50 ou 54 (a base não muda)                         |

A Situação 07 das bebidas frias só é aplicada a contribuinte varejista
(constante `CONTRIBUINTE_E_VAREJISTA_DE_BEBIDAS_FRIAS`).

## Pareamento passo a passo (EFD × Documentos Fiscais)

Para uma mesma chave de nota fiscal, a EFD e o XML podem ter quantidades diferentes de
itens, ordens trocadas ou itens agrupados. O programa liga cada linha da EFD ao item
correspondente do documento fiscal em **5 passos**:

### Passo 1 — Agrupamento pela chave do documento

`src/pareamento/polars_assignments.rs` normaliza chaves (incluindo CNPJ alfanumérico) e NCMs,
agrupa os itens de cada lado pela `chave` e faz o _inner join_ das chaves comuns. Os documentos
são independentes e processados em paralelo com Rayon em `src/pareamento/correlacao.rs`.

### Passo 2 — Conciliação de itens aglutinados ou repartidos (mesmo NCM)

Antes da otimização item a item, `src/pareamento/conciliacao.rs` verifica se, dentro da
**mesma chave e do mesmo NCM**, a soma de todos os itens da EFD bate ao centavo com a soma
de todos os itens do documento fiscal (quando os valores individuais não batem 1-a-1).
Somas parciais nunca são procuradas para evitar coincidências acidentais.

- **Aglutinação (ex.: 1 linha na EFD = 2 itens na NF-e):** se o documento tem `"LIVRO A"`
  (R$ 60,00, 0%) e `"LIVRO B"` (R$ 40,00, 0%) no NCM `4901.99.00`, e a EFD lançou R$ 100,00,
  todos os itens do grupo são Alíquota Zero -> a Situação 03 glosa automaticamente, mesmo
  com descrições diferentes.
- **Repartição (ex.: 2 linhas na EFD = 1 item na NF-e):** se a NF-e tem `"LIVRO"` (R$ 100,00,
  0%) e a EFD repartiu em R$ 40,00 e R$ 60,00, ambas as linhas recebem a glosa automática
  (as linhas excedentes não duplicam o valor da nota na planilha).
- **Grupo misto (segurança jurídica):** se a NF-e mistura `"LIVRO"` (R$ 60,00, 0%) e
  `"CADERNO"` (R$ 40,00, 1,65%/7,60%) no mesmo NCM em uma linha de R$ 100,00 na EFD, não há
  prova de quanto do crédito veio de cada item (art. 9º, § 2º, do DL nº 1.598/1977) ->
  a Situação 03 **não glosa** e não gera pendência manual.

### Passo 3 — Pré-fixação exata (`O(n)` para itens idênticos e `O(n log n)` para valores únicos)

Nos itens restantes, antes de montar a matriz do algoritmo húngaro:

- **Itens idênticos repetidos `(valor, NCM, descrição)`:** blocos com o mesmo valor em
  centavos, mesmo NCM e mesma descrição (desde que compartilhem o mesmo enquadramento fiscal
  na NF-e e não tenham colisão de prefixo com outros itens de mesmo valor) são casados em
  `O(n)` diretamente em `correlacao.rs`.
- **Valores únicos:** qualquer valor em centavos que apareça **uma única vez** na EFD e **uma
  única vez** no documento é ligado imediatamente em `munkres.rs`. Como o custo é
  estritamente subaditivo, esse par pertence obrigatoriamente ao ótimo global.

### Passo 4 — Algoritmo Húngaro (Kuhn-Munkres) em centavos inteiros

Os itens residuais vão para `src/pareamento/munkres.rs`, que opera em **centavos inteiros
(`i128`)** (sem erros de ponto flutuante `f64`) e obedece à seguinte ordem estrita de decisão:

1. **Diferença de valor** (critério soberano — nenhum desempate supera R$ 0,01):
   - Exato ao centavo (`d = 0`): custo `0` (bônus estrito de exatidão).
   - Demais diferenças (`d > 0`): `M + d` em centavos, minimizando a soma absoluta dos erros
     sem distorções de limiares arbitrários.
2. **Mesmo NCM** (`Código NCM`): 1º critério de desempate.
3. **Descrição compatível** (normalizada sem acentos e pontuação; igualdade ou prefixo de
   ao menos 8 caracteres, ex.: `"CAFÉ PILÃO"` casa com `"CAFE PILAO"`): 2º critério.
4. **Desempate côncavo (`isqrt`)**: usado apenas quando valor, NCM e descrição empatam em
   intervalos disjuntos (ex.: `[0, 1]` × `[2, 100]` escolhe `1 ↔ 2` em vez de decisão
   arbitrária pela ordem das linhas).

> O `Nº do Item` do C170 não é usado como desempate nem como fundamento de glosa porque
> muitos ERPs renumeram sequencialmente os itens ao gerar a EFD, o que fragilizaria a
> prova material perante a DRJ e o CARF.

_Exemplo didático da hierarquia:_ se a EFD tem R$ 10,00 (`NCM 1111`) e a NF-e tem
R$ 10,00 (`NCM 2222`) e R$ 10,01 (`NCM 1111`), o programa casa `10,00 ↔ 10,00`, pois a
diferença de R$ 0,01 sempre prevalece sobre o NCM. Se ambos custam R$ 10,00, vale o NCM;
se também o NCM empatar, vale a descrição do produto.

### Passo 5 — Sobrevivência exclusiva de pareamentos seguros (zero análise manual)

Ao final da conciliação e do Munkres, `correlacao.rs` testa a unicidade global de cada par:

- Em **grupos mistos** ou **empates globais** com item alternativo de **enquadramento fiscal
  distinto** (livre ou trocável sem aumentar o custo ótimo), **o vínculo com a NF-e não é
  emitido (`nfe = None`)**.
- Apenas pareamentos seguros e inequívocos sobrevivem para as análises fiscais, garantindo
  glosas totalmente automáticas e altamente resistentes a impugnações em DRJ e CARF.

Para ver o algoritmo em ação com tabelas alinhadas, indentadas e coloridas:

```bash
cargo test -- --show-output --test-threads=1 munkres_assignments_example
cargo test -- --show-output --test-threads=1 originais
```

## Rateio dos Créditos: base líquida, legislação e testes

**A regra em uma frase:** o crédito nasce apenas da parcela do custo vinculada à receita não cumulativa; a parcela vinculada à receita cumulativa é excluída, e o valor declarado permanece visível em "Crédito vinculado à Receita Bruta Total".

**Base legal:** art. 3º, §§ 7º e 8º, das Leis nº 10.637/2002 e nº 10.833/2003 (rateio proporcional pela receita bruta quando o custo serve aos dois regimes); art. 3º, § 2º, II, e § 3º (vedações de crédito); IN RFB nº 2.121/2022; e art. 49 da IN RFB nº 2.055/2021 (saldo: desconto × ressarcimento).

**As 4 etapas da consolidação (abas EFD original e após auditoria):**

1. A soma dos itens da aba "Itens de Docs Fiscais" é copiada para "Crédito vinculado à Receita Bruta Total" (valor declarado, intacto).
2. O Total é dividido em "Não Cumulativa" (NC) e "Cumulativa (Valores Excluídos)" pela proporção das receitas do período: fator = RBNC / RBTotal.
3. A parcela NC passa a ser o "Valor da Base de Cálculo das Contribuições" nas linhas de crédito e de soma (base líquida). Os itens da aba de Docs Fiscais mantêm o valor declarado na EFD.
4. A base líquida é destinada a Tributada / Não Tributada / de Exportação conforme o último dígito do CST: 0, 1, 2 = alocação direta; 3, 4, 5 = rateio no subgrupo; 6 = rateio global.

Legenda dos CSTs: 50/60 exclusivamente Tributada; 51/61 Não Tributada; 52/62 Exportação; 53/63 Tributada + Não Tributada; 54/64 Tributada + Exportação; 55/65 Não Tributada + Exportação; 56/66 as três.

Identidades verificadas pelos testes (havendo receita no período):

- Total = NC + Cumulativa (excluída)
- NC = Tributada + Não Tributada + Exportação
- Crédito apurado = alíquota × base líquida

**Exemplo comum — CST 53, fator 90%** (receitas fictícias: Tributada 40.000; Não Tributada 30.000; Exportação 20.000; Cumulativa 10.000; Total 100.000). Aquisição de 100.000:

- Total (declarado): 100.000,00
- Cumulativa (excluída): 100.000 × 10.000/100.000 = 10.000,00
- Base líquida (NC): 100.000 × 90.000/100.000 = 90.000,00
- Tributada: 90.000 × 40.000/70.000 = 51.428,57
- Não Tributada: 90.000 × 30.000/70.000 = 38.571,43
- Exportação: 0 (o CST 53 não alcança exportação)

No CST 50 (exclusivamente tributada) os 100.000 permanecem integrais na base e em Tributada; nada é excluído.

**Exemplos extremos (guardados por testes):**

- Receita total nula ou zerada: não há como ratear; o valor declarado é preservado (guard de divisão por zero).
- RBNC = 0 (período 100% cumulativo): o crédito rateado (CST 53–56 e 63–66) é integralmente excluído (NC = 0; Cumulativa = base); a apropriação direta (CST 50–52 e 60–62) ignora o fator e é preservada.
- Subgrupo zerado com RBNC positiva (CST 53 sem receita Tributada/Não Tributada): a etapa 3 permanece válida (base = NC), mas a destinação do subgrupo converge a zero — inconsistência entre o CST declarado e as receitas do período, aguardando decisão (não inventamos receita).
- Base negativa (devoluções/estornos): a proporcionalidade preserva o sinal.
- Arredondamento: as partes são arredondadas individualmente (4 casas; exibição com 2), podendo diferir do total em ±0,01; política de resíduo pendente de decisão.

**Testes de regressão que guardam estes resultados** (em `src/tests/apuracao/`): `ratear_creditos.rs`,
`base_liquida_das_linhas_de_credito.rs`, `base_liquida.rs` e `classificar_saldo.rs`.

```bash
cargo test -- --show-output tests_ratear_creditos   # matemática do rateio, com DataFrames impressos
cargo test -- --show-output base_liquida            # soma e cenários extremos
cargo test -- --show-output tests_classificar_saldo # desconto x ressarcimento
```

**Onde está no código:** `base_liquida_do_credito` em `src/apuracao/consolidacao_da_natureza.rs`
e `RateioDosCreditos` em `src/apuracao/rateio_dos_creditos.rs`.

## Devoluções de vendas (natureza 12): CST 50, sem rateio

O crédito de devolução não é um custo comum a ratear: ele reverte o débito de uma venda
específica que foi tributada. Três consequências, todas amparadas na legislação:

**1. Só gera crédito a devolução de venda cuja receita integrou a base tributada.**
O art. 192 da IN RFB nº 2.121/2022 é literal: compõem a base do crédito "os valores dos
bens recebidos em devolução no mês, cuja receita de venda tenha integrado a base de cálculo
submetida ao regime de apuração não cumulativa do próprio mês ou de mês anterior"
(art. 3º, VIII, das Leis nº 10.637/2002 e nº 10.833/2003). Vendas sob CST 04/06/07/08/09
não integraram base tributada; logo, sua devolução não gera crédito. O crédito legítimo de
devolução vincula-se exclusivamente à receita tributada no mercado interno = CST 50.

**2. Sem rateio.** A devolução reverte um débito específico de uma venda tributada; não é
custo comum a ratear. A RFB confirma que a devolução usa CST de crédito (família 50–56/60–67),
nunca o CST da venda original; combinado com a condição do art. 192, o CST aplicável é o 50.
Ratear (CST 53–56) deslocaria fração para receitas desoneradas/exportação e inflaria o saldo
ressarcível — distorção que a auditoria corrige.

**3. Fruição só por desconto/dedução.** Crédito vinculado à receita tributada (código 101)
não é passível de ressarcimento nem de compensação via PER/DCOMP; serve apenas para deduzir
débitos próprios (art. 49 da IN RFB nº 2.055/2021). O manual PER/DCOMP Web é explícito:
"para o código 101, não é passível de ressarcimento/compensação todo e qualquer crédito
vinculado à receita tributada no mercado interno"; créditos de uso somente em dedução/desconto
"não devem ser informados no PER/DCOMP Web". É o que classificar_saldo implementa.

**Exemplo.** Venda tributada de 1.000,00 (CST 01, 1,65% + 7,60%) devolvida no mês: crédito de
16,50 (PIS) + 76,00 (COFINS), sob CST 50 / código 101, sem fator cumulativo e sem rateio por
subgrupo. Se a venda original fosse de exportação (CST 08), não houve débito e a devolução
não gera crédito.

**No programa:** a aba EFD (original) preserva o CST e o código declarados; a aba
EFD (após auditoria) reclassifica a natureza 12 para CST 50 e código 101.

**Testes que guardam o resultado:** `tests_devolucao_de_vendas` e `tests_classificar_saldo`.

## Arquitetura

O fluxo, orquestrado por `src/main.rs`, é:
argumentos → leitura → pareamento → apuração → glosas → apuração auditada → gravação.

```text
src/
├── main.rs            fluxo principal
├── lib.rs             declara os módulos e reexporta a interface pública
├── ambiente.rs        informações do sistema e configuração do Polars
├── error.rs           JoinError e JoinResult
├── cli/               argumentos e exemplos (-X)
├── entrada/           leitura dos CSV
├── esquema/           colunas, tipos e tabelas de descrições
├── documentos/        chave de acesso, CNPJ, CPF, módulo 11 e modelos
├── pareamento/        Kuhn-Munkres e correlação das linhas
├── regime_fiscal/     alíquota zero, crédito presumido e monofásicos
├── glosa/             filtros e Situações de glosa
├── apuracao/          período, consolidação por natureza e rateio
├── saida/             CSV, Parquet, Excel e tratamento das colunas
├── utilitarios/       extensões e expressões do Polars
└── tests/             testes, organizados pelas mesmas pastas
```

## Desenvolvimento

```bash
cargo fmt && cargo clippy --all-targets && cargo test
```

As regras do projeto estão em `AGENTS.md`. Código, testes e documentação usam somente dados
fictícios; dados de EFD e documentos fiscais são sigilosos e não devem ser versionados.
