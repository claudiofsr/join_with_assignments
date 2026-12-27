//! Algoritmo Húngaro (Kuhn-Munkres) narrado passo a passo, para fins didáticos.
//!
//! Não é usado pelo programa, que recorre à biblioteca `pathfinding`.
//! Os testes conferem que os dois chegam ao mesmo custo mínimo.

use colored::*;

use super::imprimir_tabela;

/// Problema com a lista menor nas linhas.
pub(super) struct Problema {
    pub custos: Vec<Vec<i128>>,
    pub linhas: Vec<String>,
    pub colunas: Vec<String>,
    /// Fator que separa o custo dos valores do desempate por NCM (1: sem NCM).
    pub escala: i128,
}

impl Problema {
    /// Custo em centésimos; `+k` indica `k` pares de NCM diferente.
    pub(super) fn formatar(&self, custo: i128) -> String {
        match (custo / self.escala, custo % self.escala) {
            (valor, 0) => valor.to_string(),
            (valor, desempate) => format!("{valor}+{desempate}"),
        }
    }
}

/// Estado do algoritmo: um desconto por linha e por coluna, e o dono de cada coluna.
struct Estado {
    desconto_linha: Vec<i128>,
    desconto_coluna: Vec<i128>,
    dono: Vec<Option<usize>>,
}

impl Estado {
    fn reduzido(&self, problema: &Problema, linha: usize, coluna: usize) -> i128 {
        problema.custos[linha][coluna] - self.desconto_linha[linha] - self.desconto_coluna[coluna]
    }

    /// Matriz de custos reduzidos: zeros em amarelo e pares atuais em verde.
    fn imprimir(&self, problema: &Problema) {
        let mut cabecalho = vec!["custo reduzido".to_string()];
        cabecalho.extend(problema.colunas.iter().cloned());
        cabecalho.push("desconto".to_string());
        let mut tabela = vec![cabecalho];

        for (i, rotulo) in problema.linhas.iter().enumerate() {
            let mut linha = vec![rotulo.clone()];
            for j in 0..problema.colunas.len() {
                let custo = self.reduzido(problema, i, j);
                let texto = problema.formatar(custo);
                linha.push(if self.dono[j] == Some(i) {
                    format!("[{texto}]").green().bold().to_string()
                } else if custo == 0 {
                    texto.yellow().to_string()
                } else {
                    texto
                });
            }
            linha.push(problema.formatar(self.desconto_linha[i]));
            tabela.push(linha);
        }

        let mut rodape = vec!["desconto".to_string()];
        rodape.extend(self.desconto_coluna.iter().map(|&v| {
            if v < 0 {
                format!("-{}", problema.formatar(-v))
            } else {
                problema.formatar(v)
            }
        }));
        rodape.push(String::new());
        tabela.push(rodape);

        imprimir_tabela(tabela);
    }

    /// Acrescenta a linha `nova` ao pareamento, narrando cada decisão.
    fn incluir(&mut self, problema: &Problema, nova: usize) {
        let colunas = problema.colunas.len();
        // Menor custo reduzido até cada coluna, e a linha que o oferece.
        let mut folga: Vec<(i128, usize)> = vec![(i128::MAX, nova); colunas];
        let mut anterior: Vec<usize> = vec![nova; colunas];
        let mut visitada = vec![false; colunas];
        let mut envolvidas = vec![nova];
        let mut atual = nova;

        let livre = loop {
            for j in (0..colunas).filter(|&j| !visitada[j]) {
                let custo = self.reduzido(problema, atual, j);
                if custo < folga[j].0 {
                    folga[j] = (custo, atual);
                }
            }

            let (delta, escolhida) = (0..colunas)
                .filter(|&j| !visitada[j])
                .map(|j| (folga[j].0, j))
                .min()
                .expect("há mais colunas que linhas pareadas");

            if delta != 0 {
                println!(
                    "   • Não há zero disponível. Desconta-se {} das linhas envolvidas \
                     e cobra-se o mesmo das colunas já disputadas.",
                    problema.formatar(delta)
                );
                for &i in &envolvidas {
                    self.desconto_linha[i] += delta;
                }
                for j in 0..colunas {
                    if visitada[j] {
                        self.desconto_coluna[j] -= delta;
                    } else {
                        folga[j].0 -= delta;
                    }
                }
            }

            visitada[escolhida] = true;
            anterior[escolhida] = folga[escolhida].1;
            let linha = &problema.linhas[anterior[escolhida]];
            let coluna = &problema.colunas[escolhida];

            match self.dono[escolhida] {
                None => {
                    println!("   • {linha} tem zero em {coluna}, que está livre.");
                    break escolhida;
                }
                Some(ocupante) => {
                    println!(
                        "   • {linha} tem zero em {coluna}, já ocupada por {}. \
                         Procura-se outra opção para este.",
                        problema.linhas[ocupante]
                    );
                    envolvidas.push(ocupante);
                    atual = ocupante;
                }
            }
        };

        // Caminho de aumento: refaz o pareamento de trás para a frente.
        let mut coluna = livre;
        loop {
            let linha = anterior[coluna];
            let antiga = (0..colunas).find(|&j| self.dono[j] == Some(linha));
            self.dono[coluna] = Some(linha);

            let movimento = if antiga.is_some() {
                "passa para"
            } else {
                "fica com"
            };
            println!(
                "   => {} {movimento} {}",
                problema.linhas[linha], problema.colunas[coluna]
            );

            match antiga {
                Some(j) => coluna = j,
                None => break,
            }
        }
    }
}

/// Resolve o problema narrando as etapas; devolve o custo total mínimo.
pub(super) fn resolver(problema: &Problema) -> i128 {
    let mut estado = Estado {
        desconto_linha: vec![0; problema.linhas.len()],
        desconto_coluna: vec![0; problema.colunas.len()],
        dono: vec![None; problema.colunas.len()],
    };

    for (i, rotulo) in problema.linhas.iter().enumerate() {
        let etapa = format!("Etapa {}: entra {rotulo}", i + 1);
        println!("\n{}", etapa.yellow().bold());
        estado.incluir(problema, i);
        println!();
        estado.imprimir(problema);
    }

    // Prova de otimalidade (dualidade).
    let pares: Vec<(usize, usize)> = estado
        .dono
        .iter()
        .enumerate()
        .filter_map(|(j, dono)| dono.map(|i| (i, j)))
        .collect();
    let custo: i128 = pares.iter().map(|&(i, j)| problema.custos[i][j]).sum();
    let descontos: i128 =
        estado.desconto_linha.iter().sum::<i128>() + estado.desconto_coluna.iter().sum::<i128>();

    assert!(
        pares
            .iter()
            .all(|&(i, j)| estado.reduzido(problema, i, j) == 0)
    );
    assert!(
        (0..problema.linhas.len())
            .all(|i| { (0..problema.colunas.len()).all(|j| estado.reduzido(problema, i, j) >= 0) })
    );
    assert_eq!(custo, descontos);

    println!(
        "{}",
        "Por que este é o menor custo possível?".yellow().bold()
    );
    println!("   1. Nenhum custo reduzido é negativo: todo par custa ao menos os seus descontos.");
    println!("   2. Os pares escolhidos têm custo reduzido zero: custam exatamente os descontos.");
    println!(
        "   3. Soma dos descontos = {} = custo total dos pares. Nada pode custar menos.\n",
        problema.formatar(descontos)
    );

    custo
}
