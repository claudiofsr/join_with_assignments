//! Testes originais de Munkres com apresentação visual alinhada, indentada e colorida
//! via `tabled` e algoritmo Húngaro narrado passo a passo.
//!
//! `cargo test -- --show-output --test-threads=1 originais`

use colored::*;

use super::exibicao::{Item, parear_e_exibir};
use super::*;

/// Pareia por valor e exibe as tabelas coloridas e o passo a passo didático.
fn parear<T, U>(titulo: &str, array01: &[T], array02: &[U]) -> JoinResult<Vec<(usize, usize)>>
where
    T: Copy,
    U: Copy,
    f64: From<T> + From<U>,
{
    println!("\n{}", format!("=== {titulo} ===").cyan().bold());
    let efd: Vec<Item> = array01.iter().map(|&v| (f64::from(v), "")).collect();
    let nfe: Vec<Item> = array02.iter().map(|&v| (f64::from(v), "")).collect();
    parear_e_exibir(&efd, &nfe)
}

#[test]
/// linhas > colunas
///
/// `cargo test -- --show-output originais::munkres_assignments_example01`
fn munkres_assignments_example01() -> JoinResult<()> {
    let array01 = [20.01, 2.34, 5.0, 35.2, 456.04, -15.2, 47.65]; // linhas
    let array02 = [35.2, 2.34, 0.1, 22.6, 99.03]; // colunas

    assert_eq!(
        parear("Exemplo 01 (linhas > colunas)", &array01, &array02)?,
        [(0, 3), (1, 1), (2, 2), (3, 0), (6, 4)]
    );

    Ok(())
}

#[test]
/// linhas < colunas
///
/// `cargo test -- --show-output originais::munkres_assignments_example02`
fn munkres_assignments_example02() -> JoinResult<()> {
    let array01 = [35.2, 2.34, 0.1, 22.6, 99.03]; // linhas
    let array02 = [20.01, 2.34, 5.0, 35.2, 456.04, -15.2, 47.65]; // colunas

    assert_eq!(
        parear("Exemplo 02 (linhas < colunas)", &array01, &array02)?,
        [(0, 3), (1, 1), (2, 2), (3, 0), (4, 6)]
    );

    Ok(())
}

#[test]
/// linhas = colunas
///
/// `cargo test -- --show-output originais::munkres_assignments_example03`
fn munkres_assignments_example03() -> JoinResult<()> {
    let array01 = [35.2, 2.34, 0.1, 22.6, 99.03]; // linhas
    let array02 = [20.01, 2.34, 5.0, 35.2, 456.04]; // colunas

    assert_eq!(
        parear("Exemplo 03 (linhas = colunas)", &array01, &array02)?,
        [(0, 3), (1, 1), (2, 2), (3, 0), (4, 4)]
    );

    Ok(())
}

#[test]
/// linhas > colunas: i32 nas linhas e f64 nas colunas
///
/// `cargo test -- --show-output originais::munkres_assignments_example04`
fn munkres_assignments_example04() -> JoinResult<()> {
    let array01: [i32; 7] = [20, 2, 5, 35, 456, -15, 47]; // linhas
    let array02: [f64; 5] = [35.2, 2.34, 0.1, 22.6, 99.03]; // colunas

    // (2 <-> 0,10) + (5 <-> 2,34) soma 1,90 + 2,66 = 4,56 < 0,34 + 4,90 = 5,24.
    assert_eq!(
        parear(
            "Exemplo 04 (linhas > colunas, tipos mistos)",
            &array01,
            &array02
        )?,
        [(0, 3), (1, 2), (2, 1), (3, 0), (6, 4)]
    );

    Ok(())
}

#[test]
/// linhas = colunas
///
/// `cargo test -- --show-output originais::munkres_assignments_example05`
fn munkres_assignments_example05() -> JoinResult<()> {
    let array01 = [2.34, 0.1]; // linhas
    let array02 = [2.34, 5.0]; // colunas

    assert_eq!(
        parear("Exemplo 05 (2 x 2)", &array01, &array02)?,
        [(0, 0), (1, 1)]
    );

    Ok(())
}

#[test]
/// linhas > colunas, com valores repetidos
///
/// `cargo test -- --show-output originais::munkres_assignments_example06`
fn munkres_assignments_example06() -> JoinResult<()> {
    let array01 = [
        20.01, 35.2, 2.34, 5.0, 35.2, 2.34, -15.2, 35.2, 35.2, 47.65, 2.36,
    ]; // linhas
    let array02 = [35.2, 2.34, 0.1, 22.6, 99.03, 35.2, 2.35]; // colunas

    assert_eq!(
        parear(
            "Exemplo 06 (valores repetidos e aproximados)",
            &array01,
            &array02
        )?,
        [(0, 3), (1, 0), (2, 1), (4, 5), (5, 2), (9, 4), (10, 6)]
    );

    Ok(())
}
