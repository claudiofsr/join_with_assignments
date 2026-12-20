# join_with_assignments

Este programa alinha (pareia) dois arquivos CSV com o Polars: de um lado a escrituração da
EFD Contribuições e, de outro, os documentos fiscais (NF-e/CT-e). O objetivo é descobrir
qual item de um arquivo corresponde a qual item do outro, mesmo quando os valores não
batem exatamente.

**O problema do pareamento.** Para uma mesma chave de documento, cada lado pode ter vários
itens. Precisamos ligar cada item da EFD ao item mais parecido do documento fiscal, de modo
que a soma das diferenças seja a menor possível. Esse é o clássico problema de atribuição
(assignment problem), resolvido aqui pelo algoritmo de Kuhn-Munkres (algoritmo húngaro),
que encontra o pareamento de custo mínimo.

**Por que agrupar antes de parear.** O pareamento é feito por documento, não sobre o arquivo
inteiro. Por isso, primeiro agrupamos as linhas pela chave de agregação e reunimos, em
listas, os números das linhas e os valores dos itens de cada lado:

```rust
let lf_groupby: LazyFrame = lazyframe
    .group_by([col(my_table.side_a.column_aggregation)]) // a chave (ex.: chave do documento)
    .agg([
        col(my_table.side_a.column_count_lines), // lista: nº das linhas daquele documento
        col(my_table.side_a.column_item_values), // lista: valores dos itens daquele documento
    ]);
```

Lendo o trecho: o group_by junta todas as linhas que compartilham a mesma chave; o agg, em
vez de somar, mantém cada coluna como uma lista por grupo. Assim, cada linha do resultado
representa um documento e carrega duas listas — os números das linhas e os valores dos
itens. É exatamente esse par de listas (EFD x documento fiscal) que o Kuhn-Munkres recebe
para calcular o pareamento ótimo.

**Ver o algoritmo em ação.** Para acompanhar o pareamento de custo mínimo entre dois
conjuntos de números, execute o teste com saída didática:

```bash
git clone https://github.com/claudiofsr/join_with_assignments.git
cd join_with_assignments
cargo test -- --show-output munkres_assignments_example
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

**Testes de regressão que guardam estes resultados:**
- rateio_dos_creditos::tests_ratear_creditos — matemática do rateador (fatores 90% e 75%) e divisão por zero; imprime os DataFrames de entrada e saída (display didático).
- consolidacao_da_natureza::tests_base_liquida_das_linhas_de_credito (src/tests/base_liquida_das_linhas_de_credito.rs) — 7 cenários: líquida no CST 53; diretas 50/51/52/60–62; rateios 54/55/56/63–66; receita zerada; RBNC zerada; subgrupo zerado; base negativa.
- consolidacao_da_natureza::tests_base_liquida — linha de soma: base = NC e Total = líquida + excluída.
- consolidacao_da_natureza::tests_classificar_saldo — desconto, ressarcimento e contribuição a recolher (art. 49 da IN RFB nº 2.055/2021).

**Como executar apenas estes testes, com display didático:**

```bash
# Matemática do rateio com DataFrames impressos (entrada e resultado):
cargo test -- --show-output tests_ratear_creditos

# Base líquida: soma + os 7 cenários extremos (8 testes):
cargo test -- --show-output base_liquida

# Um cenário específico:
cargo test -- --show-output rbnc_zerada

# Saldo (desconto × ressarcimento):
cargo test -- --show-output tests_classificar_saldo

# Saída ao vivo, sem captura:
cargo test -- --nocapture tests_ratear_creditos
```

--show-output exibe ao final a saída dos testes aprovados; --nocapture transmite ao vivo. Os testes de src/tests/ são guardas silenciosos (apenas asserções); as tabelas didáticas de DataFrames vêm de tests_ratear_creditos.

**Onde está no código:** etapa 3 e base_liquida_do_credito em consolidacao_da_natureza.rs (ratear_bc_dos_creditos_conforme_receita_segregada); o rateador em rateio_dos_creditos.rs (RateioDosCreditos).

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

**Testes que guardam o resultado:** tests_devolucao_de_vendas (original preservado × auditoria
CST 50/101) e tests_classificar_saldo (fruição por desconto).

```bash
cargo test -- --show-output tests_devolucao_de_vendas
cargo test -- --show-output tests_classificar_saldo
```