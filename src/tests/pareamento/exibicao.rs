//! Visualização didática e colorida do pareamento (usada somente pelos testes).

use colored::*;
use tabled::{
    builder::Builder,
    settings::{Alignment, Style},
};

use super::*;

#[path = "passo_a_passo.rs"]
mod passo_a_passo;
use passo_a_passo::{Problema, resolver};

/// Um item de um dos lados: valor e NCM (vazio, se não interessar ao exemplo).
pub(super) type Item = (f64, &'static str);

/// Os dois lados de um documento e o pareamento escolhido pelo programa.
struct Exemplo<'a> {
    efd: &'a [Item],
    nfe: &'a [Item],
    pares: Vec<(usize, usize)>,
    folga: f64,
}

impl Exemplo<'_> {
    fn mesmo_ncm(&self, i: usize, j: usize) -> bool {
        !self.efd[i].1.is_empty() && self.efd[i].1 == self.nfe[j].1
    }

    /// Custo dos valores do par, em centésimos (sem o desempate).
    fn custo(&self, i: usize, j: usize) -> JoinResult<i64> {
        peso(self.efd[i].0, self.nfe[j].0, self.folga)
    }

    fn rotulo(lado: &str, itens: &[Item], indice: usize) -> String {
        let (valor, ncm) = itens[indice];
        format!("{lado}[{indice}] {valor} {ncm}").trim().to_string()
    }

    /// Matriz EFD (linhas) x Documento (colunas), destacando os pares informados.
    fn imprimir_matriz(&self, destacados: &[(usize, usize)]) -> JoinResult<()> {
        let mut cabecalho = vec![String::new()];
        cabecalho.extend(
            (0..self.nfe.len()).map(|j| Self::rotulo("Doc", self.nfe, j).cyan().to_string()),
        );
        let mut tabela = vec![cabecalho];

        for i in 0..self.efd.len() {
            let mut linha = vec![Self::rotulo("EFD", self.efd, i).cyan().to_string()];
            for j in 0..self.nfe.len() {
                let marca = if self.mesmo_ncm(i, j) { "*" } else { "" };
                let texto = format!("{}{marca}", self.custo(i, j)?);
                linha.push(if destacados.contains(&(i, j)) {
                    texto.green().bold().to_string()
                } else {
                    texto
                });
            }
            tabela.push(linha);
        }

        imprimir_tabela(tabela);
        Ok(())
    }

    /// Passo 1: explica como os custos são formados.
    fn explicar_custos(&self) -> JoinResult<()> {
        titulo("Passo 1 - Matriz de custos");
        println!("Cada célula é o custo de parear um item da EFD com um item do Documento.");
        println!(
            "Sendo d = |valor EFD - valor Doc| e folga = maior valor = {}:",
            self.folga
        );
        println!("   d < 1,00  -> custo = d x (1 + folga)   (valores quase iguais: barato)");
        println!("   d >= 1,00 -> custo = d + folga         (valores distintos: caro)");
        println!("O custo é expresso em centésimos (x 100). '*' marca itens de mesmo NCM.\n");

        let (d, custo) = ((self.efd[0].0 - self.nfe[0].0).abs(), self.custo(0, 0)?);
        println!(
            "Exemplo: EFD[0] x Doc[0]: d = |{} - {}| = {d:.2} -> custo {custo}\n",
            self.efd[0].0, self.nfe[0].0
        );
        self.imprimir_matriz(&[])
    }

    /// Passo 2: executa o algoritmo narrado e devolve o custo mínimo dos valores.
    fn explicar_algoritmo(&self) -> JoinResult<()> {
        titulo("Passo 2 - Algoritmo Húngaro (Kuhn-Munkres)");
        let invertido = self.efd.len() > self.nfe.len();
        let com_ncm = self
            .efd
            .iter()
            .chain(self.nfe)
            .any(|item| !item.1.is_empty());

        let (linhas, colunas) = (
            self.efd.len().min(self.nfe.len()),
            self.efd.len().max(self.nfe.len()),
        );
        let escala = if com_ncm { linhas as i128 + 1 } else { 1 };

        let ((lado_linha, itens_linha), (lado_coluna, itens_coluna)) = if invertido {
            (("Doc", self.nfe), ("EFD", self.efd))
        } else {
            (("EFD", self.efd), ("Doc", self.nfe))
        };
        println!("A lista menor ({lado_linha}, {linhas} itens) ocupa as linhas e cada um");
        println!("dos seus itens recebe um par entre os {colunas} itens de {lado_coluna}.");
        println!("Cada linha e cada coluna têm um desconto, que começa em zero:");
        println!("   custo reduzido = custo - desconto da linha - desconto da coluna");
        println!("Os pares só podem ser formados onde o custo reduzido é zero.");
        println!("Legenda: [n] em verde = par atual; 0 em amarelo = zero disponível.");
        if com_ncm {
            println!("Desempate: '+1' é NCM diferente; só importa entre valores de mesmo custo.");
        }

        let mut custos = Vec::with_capacity(linhas);
        for l in 0..linhas {
            let mut custos_da_linha = Vec::with_capacity(colunas);
            for c in 0..colunas {
                let (i, j) = if invertido { (c, l) } else { (l, c) };
                let desempate = i128::from(com_ncm && !self.mesmo_ncm(i, j));
                custos_da_linha.push(i128::from(self.custo(i, j)?) * escala + desempate);
            }
            custos.push(custos_da_linha);
        }

        let problema = Problema {
            linhas: (0..linhas)
                .map(|l| Self::rotulo(lado_linha, itens_linha, l))
                .collect(),
            colunas: (0..colunas)
                .map(|c| Self::rotulo(lado_coluna, itens_coluna, c))
                .collect(),
            custos,
            escala,
        };
        let custo_narrado = resolver(&problema);

        // O programa (biblioteca pathfinding) deve chegar ao mesmo custo mínimo.
        let mut custo_programa = 0;
        for &(i, j) in &self.pares {
            let desempate = i128::from(com_ncm && !self.mesmo_ncm(i, j));
            custo_programa += i128::from(self.custo(i, j)?) * escala + desempate;
        }
        assert_eq!(custo_narrado, custo_programa);

        Ok(())
    }

    /// Passo 3: resume os pares escolhidos pelo programa.
    fn explicar_solucao(&self) -> JoinResult<()> {
        titulo("Passo 3 - Pareamento adotado pelo programa");
        let mut soma = 0;

        for &(i, j) in &self.pares {
            let (a, b) = (self.efd[i].0, self.nfe[j].0);
            let ncm = match (self.mesmo_ncm(i, j), self.efd[i].1.is_empty()) {
                (true, _) => ", mesmo NCM".green().to_string(),
                (false, false) => ", NCM diferente".red().to_string(),
                (false, true) => String::new(),
            };
            soma += self.custo(i, j)?;
            println!(
                "   EFD[{i}] = {a} <-> Doc[{j}] = {b}  (diferença {:.2}{ncm})",
                (a - b).abs()
            );
        }

        self.explicar_sobras("EFD", self.efd, self.pares.iter().map(|par| par.0));
        self.explicar_sobras("Doc", self.nfe, self.pares.iter().map(|par| par.1));
        println!("Custo total dos valores: {soma}\n");

        self.imprimir_matriz(&self.pares)
    }

    /// Lista os itens da lista maior que ficaram sem par.
    fn explicar_sobras(&self, lado: &str, itens: &[Item], pareados: impl Iterator<Item = usize>) {
        let pareados: Vec<usize> = pareados.collect();
        for indice in (0..itens.len()).filter(|i| !pareados.contains(i)) {
            println!("   {} fica sem par", Self::rotulo(lado, itens, indice));
        }
    }
}

/// Pareia os itens e explica, passo a passo, como se chega à solução.
pub(super) fn parear_e_exibir(efd: &[Item], nfe: &[Item]) -> JoinResult<Vec<(usize, usize)>> {
    let valores = |itens: &[Item]| itens.iter().map(|item| item.0).collect::<Vec<f64>>();
    let mut exemplo = Exemplo {
        efd,
        nfe,
        pares: Vec::new(),
        folga: efd
            .iter()
            .chain(nfe)
            .fold(0.0, |maior: f64, item| maior.max(item.0.abs())),
    };
    exemplo.pares =
        munkres_assignments(&valores(efd), &valores(nfe), |i, j| exemplo.mesmo_ncm(i, j))?;

    println!("\nEFD ({} itens): {:?}", efd.len(), valores(efd));
    println!("Documento ({} itens): {:?}", nfe.len(), valores(nfe));

    if exemplo.pares.is_empty() {
        println!("Uma das listas está vazia: não há o que parear.");
    } else {
        exemplo.explicar_custos()?;
        exemplo.explicar_algoritmo()?;
        exemplo.explicar_solucao()?;
    }

    Ok(exemplo.pares)
}

/// Título colorido de uma seção.
fn titulo(texto: &str) {
    println!("\n{}\n", format!("=== {texto} ===").yellow().bold());
}

/// Desenha uma tabela no terminal.
fn imprimir_tabela(linhas: Vec<Vec<String>>) {
    let tabela = Builder::from_iter(linhas)
        .build()
        .with(Alignment::right())
        .with(Style::rounded())
        .to_string();
    println!("{tabela}");
}
