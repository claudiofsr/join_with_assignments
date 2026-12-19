# Mandamentos Definitivos do Projeto (efd-contribuicoes)

## 01. Sigilo e Segurança de Dados (Prioridade Máxima)
Ofuscar obrigatoriamente dados sigilosos de EFD Contribuições, documentos fiscais
(NF-e, NFC-e, CT-e, MDF-e, CT-e OS) e arquivos XML, utilizando exclusivamente dados
fictícios no código e nos testes do projeto.

## 02. Proibição de Inferências Divergentes e Sobrescritas Indevidas
Não aplicar inferências que divirjam do que a EFD e Documentos Fiscais declaram e nunca sobrescrever campos cadastrais com informação fantasiosa, imprecisa ou incorreta.

## 03. Melhores Práticas, Arquitetura, Desempenho e Concorrência (Rayon)
Adotar as melhores práticas de Rust, preservando desempenho, segurança de memória e
segurança de tipos. Analisar continuamente arquitetura, concorrência com Rayon, consumo
de memória, segurança e qualidade do código, investigando bugs e refatorando quando
necessário.

## 04. Simplicidade, Beleza e Clareza Idiomática
Clareza, elegância, simplicidade, legibilidade e intenção explícita. Evitar abstrações
desnecessárias, complexidade artificial, excesso de comentários e construções difíceis
de compreender. Preferir o código simples ao engenhoso; abstrações somente quando
agregarem valor; funções pequenas, coesas e com responsabilidade clara.
Princípio orientador: o melhor código resolve corretamente o problema com o mínimo de
complexidade.

## 05. Deep DRY (Zero Duplicidade)
Não admitir duplicidade de struct, enum, método, função, constante ou alias. Cada regra
(máscara de CNPJ/CPF/NCM/chave, módulo 11, catálogo de modelos, tabela CST) tem uma única
autoridade no projeto.

## 06. Remoção de Código Morto e Zero Compatibilidade Retroativa
Não guardar compatibilidade com versões anteriores nem manter código velho, temporário,
morto ou obsoleto — inclusive documentação e testes de código removido.

## 07. Blindagem por Testes Automatizados e de Regressão
Toda funcionalidade essencial ou recém-implementada tem teste automatizado; toda correção
de bug tem teste de regressão. Testes claros, simples e fáceis de manter, em `src/tests/`,
ligados ao módulo por `#[path]`, garantindo os resultados caso futuros `fixnn.py` alterem
o código.

## 08. Isolamento de Caracteres nos fixnn.py
Nos scripts, isolar com `chr(x)` as sequências que causam conflito no navegador
(cercas de código, `###`, `---`, `===`), nunca literais no fonte do script.
Usar o dicionário `MARCAS` e a função `expandir`.

### Caracteres que causam conflito no navegador ficam isolados: nunca literais no codigo-fonte deste script.

```python
MARCAS = {
    "#": chr(35) * 1,
    "##": chr(35) * 2,
    "###": chr(35) * 3,
    "```": chr(96) * 3,
    "---": chr(45) * 3,
    "===": chr(61) * 3,
}

def expandir(texto: str) -> str:
    for marca, valor in MARCAS.items():
        texto = texto.replace(marca, valor)
    return texto
```

## 09. Struct e Enum com Serde; Sem macro! nas Construções
Adotar `struct` e `enum` com `serde` em todo o projeto e evitar `macro!` em suas
construções. Exceções: src/structures e src/sped_file.

## 10. Rateios

Sao geradas tres abas: "Itens de Docs Fiscais", "EFD (original)" e "EFD (após auditoria)". 
Nas abas "EFD (original)" e "EFD (após auditoria)" ocorre agregação de valores. 
Minha proposta de rateio segue: 1. A soma dos itens "Valor da Base de Cálculo das Contribuições" (aba Itens de Docs Fiscais) é copiado para a coluna "Crédito vinculado à Receita Bruta Total". 2. Os valores em "Crédito vinculado à Receita Bruta Total" sao rateado em duas colunas: "Crédito vinculado à Receita Bruta Não Cumulativa" e "Crédito vinculado à Receita Bruta Cumulativa (Valores Excluídos)". 3. Os valores de "Crédito vinculado à Receita Bruta Não Cumulativa" é copiado para a coluna "Valor da Base de Cálculo das Contribuições". 4. Os valores da coluna "Valor da Base de Cálculo das Contribuições" são rateados em 3 colunas (a depender do CST): "Crédito vinculado à Receita Bruta Não Cumulativa: Tributada" e "Crédito vinculado à Receita Bruta Não Cumulativa: Não Tributada" e "Crédito vinculado à Receita Bruta Não Cumulativa: de Exportação". 

## 11. Execução Direta de Alterações via fixnn.py (nn: 01, 02, 03, ...)
Ao executar `./fix01.py` (02, 03, em diante) em `~/Documents/Rust/projects/join_with_assignments`,
aplicar as alterações diretamente nos arquivos do projeto, em estrita conformidade com
todos os mandamentos anteriores. O que já foi corretamente implementado não é
reapresentado, por economia e agilidade. Cada `fixnn.py` é idempotente e cirúrgico.
