/// Texto exibido por `--exemplos` (-X).
pub(crate) const EXEMPLOS: &str = r#"EXEMPLOS DE USO (nomes e dados fictícios)

1) Uso básico: gera a planilha "EFD Contribuicoes x Documentos Fiscais.xlsx"
   join-with-assignments -1 efd.csv -2 docs.csv

2) Auditoria de um período, com CSV e Parquet além do XLSX
   join-with-assignments -1 efd.csv -2 docs.csv -s 202401 -f 202412 -c -p

3) Delimitadores de entrada (-a, -b) e de saída (-d); 'tab' para tabulação
   join-with-assignments -1 efd.csv -2 docs.csv -a '|' -b ';' -d tab -c

   Também por variáveis de ambiente:
   DELIMITER_INPUT_1='|' DELIMITER_INPUT_2=';' join-with-assignments -1 efd.csv -2 docs.csv

4) Filtros da aba de itens (a apuração considera sempre todos os lançamentos)
   # somente entradas com crédito (CST 50 a 66):
   join-with-assignments -1 efd.csv -2 docs.csv -o
   # sem as operações de saída (CST 01 a 49):
   join-with-assignments -1 efd.csv -2 docs.csv -e
   # manter as colunas inteiramente vazias:
   join-with-assignments -1 efd.csv -2 docs.csv -k

5) Planilha Excel e memória (-m: constant | low | memory)
   # arquivos grandes, pouca memória:
   join-with-assignments -1 efd.csv -2 docs.csv -m constant
   # máquina com memória sobrando, geração paralela:
   join-with-assignments -1 efd.csv -2 docs.csv -m memory
   # somente CSV, sem planilha:
   join-with-assignments -1 efd.csv -2 docs.csv -cx

6) Gerar arquivos de EFD e documentos fiscais a partir dos XMLs (programa read-xml)
   efd-contribuicoes -pnr 1 3
   read-xml -catrb --collapse-spaces
   cruzamento-fiscal -e "novo/Info do Contribuinte EFD Contribuicoes.csv"
   join-with-assignments -1 'Info do Contribuinte EFD Contribuicoes.csv' \
                         -2 'Info da Receita sobre o Contribuinte.csv' -cpo

7) Sigilo: um diretório por contribuinte
   Os arquivos são gravados no diretório atual e substituem os de mesmo nome.
   mkdir auditoria_ficticia && cd auditoria_ficticia
   join-with-assignments -1 ../efd.csv -2 ../docs.csv

ARQUIVOS GERADOS
   EFD Contribuicoes x Documentos Fiscais.xlsx
       abas: Itens de Docs Fiscais, EFD (original) e EFD (após auditoria)
   df_itens_de_docs_fiscais_result.{csv,parquet}            (-c, -p)
   df_consolidacao_natureza_da_bcalc.{csv,parquet}          (-c, -p)
   df_consolidacao_natureza_da_bcalc_result.{csv,parquet}   (-c, -p)
   dataframe_situacao06a.txt e dataframe_situacao06b.txt
       documentos usados em mais de um período (somente se houver)

PREFERÊNCIAS
   Somente os delimitadores e -m ficam gravados em
   ~/.config/join-with-assignments/default-config.toml.
   Arquivos, período e demais opções valem apenas para a execução atual.

Lista completa de argumentos: join-with-assignments --help
"#;

/// Imprime exemplos típicos e completos de uso (dados fictícios).
pub(crate) fn imprimir_exemplos() {
    println!(
        "join-with-assignments v{} — EFD Contribuições x Documentos Fiscais\n{}\n\n{EXEMPLOS}",
        env!("CARGO_PKG_VERSION"),
        env!("CARGO_PKG_AUTHORS"),
    );
}
