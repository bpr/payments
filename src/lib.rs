use csv::StringRecord;
use rust_decimal::prelude::*;
use serde::Serialize;
use ahash::{AHashMap, AHashSet};
use std::fs::File;
use std::io::BufReader;

// ---------------------------------------------------------------------------
// Error types
// ---------------------------------------------------------------------------

/// Errors that can occur while parsing a single CSV record into a [`Txn`].
/// These are always handled internally (logged and skipped); they never
/// propagate to the caller of [`process`] or [`process_file`].
#[derive(Debug)]
enum ParseTxnError {
    UnknownType,
    NonPositiveAmount,
    InvalidRecord,
    ParseInt(std::num::ParseIntError),
    ParseDecimal(rust_decimal::Error),
}

impl std::fmt::Display for ParseTxnError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnknownType => f.write_str("unknown transaction type"),
            Self::NonPositiveAmount => f.write_str("amount must be positive"),
            Self::InvalidRecord => f.write_str("invalid record"),
            Self::ParseInt(e) => write!(f, "invalid integer field: {e}"),
            Self::ParseDecimal(e) => write!(f, "invalid decimal field: {e}"),
        }
    }
}

impl std::error::Error for ParseTxnError {}

impl From<std::num::ParseIntError> for ParseTxnError {
    fn from(e: std::num::ParseIntError) -> Self {
        Self::ParseInt(e)
    }
}

impl From<rust_decimal::Error> for ParseTxnError {
    fn from(e: rust_decimal::Error) -> Self {
        Self::ParseDecimal(e)
    }
}

/// Errors that can be returned from [`process`] and [`process_file`].
#[derive(Debug)]
pub enum Error {
    Io(std::io::Error),
    Csv(csv::Error),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::Csv(e) => write!(f, "CSV error: {e}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<csv::Error> for Error {
    fn from(e: csv::Error) -> Self {
        Self::Csv(e)
    }
}

// ---------------------------------------------------------------------------

type ClientId = u16;
type TxnId = u32;

struct AccountInfo {
    available: Decimal,
    held: Decimal,
    is_locked: bool,
}

impl Default for AccountInfo {
    fn default() -> Self {
        Self {
            available: Decimal::ZERO,
            held: Decimal::ZERO,
            is_locked: false,
        }
    }
}

/// Whether a stored transaction was a deposit or withdrawal.
/// This matters for dispute/resolve/chargeback semantics.
#[derive(Clone, Copy)]
enum TxnKind {
    Deposit,
    Withdrawal,
}

#[derive(Clone, Copy)]
enum Txn {
    Deposit {
        client: ClientId,
        tx: TxnId,
        amount: Decimal,
    },
    Withdrawal {
        client: ClientId,
        tx: TxnId,
        amount: Decimal,
    },
    Dispute {
        client: ClientId,
        tx: TxnId,
    },
    Resolve {
        client: ClientId,
        tx: TxnId,
    },
    Chargeback {
        client: ClientId,
        tx: TxnId,
    },
}

fn parse_txn(r: &StringRecord) -> Result<Txn, ParseTxnError> {
    match r.len() {
        3 => {
            let client = r.get(1).unwrap().parse::<ClientId>()?;
            let tx = r.get(2).unwrap().parse::<TxnId>()?;
            match r.get(0) {
                Some("dispute") => Ok(Txn::Dispute { client, tx }),
                Some("resolve") => Ok(Txn::Resolve { client, tx }),
                Some("chargeback") => Ok(Txn::Chargeback { client, tx }),
                _ => Err(ParseTxnError::UnknownType),
            }
        }
        4 => {
            let client = r.get(1).unwrap().parse::<ClientId>()?;
            let tx = r.get(2).unwrap().parse::<TxnId>()?;
            let amount = r.get(3).unwrap().parse::<Decimal>()?.round_dp(4);
            if amount <= Decimal::ZERO {
                return Err(ParseTxnError::NonPositiveAmount);
            }
            match r.get(0) {
                Some("deposit") => Ok(Txn::Deposit { client, tx, amount }),
                Some("withdrawal") => Ok(Txn::Withdrawal { client, tx, amount }),
                _ => Err(ParseTxnError::UnknownType),
            }
        }
        _ => Err(ParseTxnError::InvalidRecord),
    }
}

#[derive(Serialize)]
struct AccountOutput {
    client: ClientId,
    available: String,
    held: String,
    total: String,
    locked: bool,
}

fn fmt_decimal(d: Decimal) -> String {
    format!("{:.4}", d)
}

pub fn process_file(filename: &str) -> Result<(), Error> {
    let file = File::open(filename)?;
    process(BufReader::new(file), std::io::stdout())
}

/// Core processing logic, separated for testability.
pub fn process<R: std::io::Read, W: std::io::Write>(reader: R, writer: W) -> Result<(), Error> {
    let mut rdr = csv::ReaderBuilder::new()
        .flexible(true)
        .trim(csv::Trim::All)
        .comment(Some(b'#'))
        .from_reader(reader);

    // ClientId is u16, so all 65536 possible IDs fit in a flat array. This gives
    // a guaranteed O(1) lookup with no hashing and better cache behaviour than a
    // HashMap for workloads with many distinct clients.
    let mut accounts: Vec<Option<AccountInfo>> = (0..=u16::MAX).map(|_| None).collect();
    // Stores (kind, client, amount) for every confirmed deposit or withdrawal.
    let mut transactions: AHashMap<TxnId, (TxnKind, ClientId, Decimal)> = AHashMap::new();
    let mut disputed: AHashSet<TxnId> = AHashSet::new();

    for result in rdr.records() {
        let record = match result {
            Ok(r) => r,
            Err(e) => {
                eprintln!("Skipping malformed record: {}", e);
                continue;
            }
        };

        let txn = match parse_txn(&record) {
            Ok(t) => t,
            Err(e) => {
                eprintln!("Skipping invalid transaction: {}", e);
                continue;
            }
        };

        match txn {
            Txn::Deposit { client, tx, amount } => {
                let acct = accounts[client as usize].get_or_insert_with(AccountInfo::default);
                if acct.is_locked {
                    eprintln!("Account {} is locked, skipping deposit {}", client, tx);
                    continue;
                }
                if transactions.contains_key(&tx) {
                    eprintln!("Duplicate transaction id {}, skipping", tx);
                    continue;
                }
                transactions.insert(tx, (TxnKind::Deposit, client, amount));
                acct.available += amount;
            }

            Txn::Withdrawal { client, tx, amount } => {
                let acct = accounts[client as usize].get_or_insert_with(AccountInfo::default);
                if acct.is_locked {
                    eprintln!("Account {} is locked, skipping withdrawal {}", client, tx);
                    continue;
                }
                if transactions.contains_key(&tx) {
                    eprintln!("Duplicate transaction id {}, skipping", tx);
                    continue;
                }
                if acct.available < amount {
                    eprintln!("Insufficient funds for withdrawal {}, skipping", tx);
                    continue;
                }
                transactions.insert(tx, (TxnKind::Withdrawal, client, amount));
                acct.available -= amount;
            }

            Txn::Dispute { client, tx } => {
                let (kind, txn_client, amount) = match transactions.get(&tx) {
                    Some(&t) => t,
                    None => {
                        eprintln!("Dispute for unknown tx {}, ignoring", tx);
                        continue;
                    }
                };
                if txn_client != client {
                    eprintln!("Dispute tx {} client mismatch, ignoring", tx);
                    continue;
                }
                if disputed.contains(&tx) {
                    eprintln!("Transaction {} already disputed, ignoring", tx);
                    continue;
                }
                let acct = accounts[client as usize]
                    .as_mut()
                    .expect("account must exist for a recorded transaction");
                if acct.is_locked {
                    eprintln!("Account {} is locked, skipping dispute", client);
                    continue;
                }
                match kind {
                    TxnKind::Deposit => {
                        // Funds are in the account; move from available to held.
                        acct.available -= amount;
                        acct.held += amount;
                    }
                    TxnKind::Withdrawal => {
                        // Funds already left the account. Place the disputed amount in held
                        // to represent the potential obligation to reverse the withdrawal.
                        // Total increases temporarily to reflect the owed-back amount.
                        acct.held += amount;
                    }
                }
                disputed.insert(tx);
            }

            Txn::Resolve { client, tx } => {
                let (kind, txn_client, amount) = match transactions.get(&tx) {
                    Some(&t) => t,
                    None => {
                        eprintln!("Resolve for unknown tx {}, ignoring", tx);
                        continue;
                    }
                };
                if txn_client != client {
                    eprintln!("Resolve tx {} client mismatch, ignoring", tx);
                    continue;
                }
                if !disputed.contains(&tx) {
                    eprintln!("Resolve on undisputed tx {}, ignoring", tx);
                    continue;
                }
                let acct = accounts[client as usize]
                    .as_mut()
                    .expect("account must exist for a recorded transaction");
                if acct.is_locked {
                    eprintln!("Account {} is locked, skipping resolve", client);
                    continue;
                }
                match kind {
                    TxnKind::Deposit => {
                        // Dispute resolved: return funds from held back to available.
                        acct.held -= amount;
                        acct.available += amount;
                    }
                    TxnKind::Withdrawal => {
                        // Dispute resolved: withdrawal was legitimate; release the held obligation.
                        acct.held -= amount;
                    }
                }
                disputed.remove(&tx);
            }

            Txn::Chargeback { client, tx } => {
                let (kind, txn_client, amount) = match transactions.get(&tx) {
                    Some(&t) => t,
                    None => {
                        eprintln!("Chargeback for unknown tx {}, ignoring", tx);
                        continue;
                    }
                };
                if txn_client != client {
                    eprintln!("Chargeback tx {} client mismatch, ignoring", tx);
                    continue;
                }
                if !disputed.contains(&tx) {
                    eprintln!("Chargeback on undisputed tx {}, ignoring", tx);
                    continue;
                }
                let acct = accounts[client as usize]
                    .as_mut()
                    .expect("account must exist for a recorded transaction");
                if acct.is_locked {
                    eprintln!("Account {} is locked, skipping chargeback", client);
                    continue;
                }
                match kind {
                    TxnKind::Deposit => {
                        // Deposit reversed: remove the held funds (total decreases).
                        acct.held -= amount;
                    }
                    TxnKind::Withdrawal => {
                        // Withdrawal reversed: return the held obligation to available.
                        acct.held -= amount;
                        acct.available += amount;
                    }
                }
                acct.is_locked = true;
                disputed.remove(&tx);
            }
        }
    }

    let mut wtr = csv::Writer::from_writer(writer);
    for (client_id, acct) in accounts
        .iter()
        .enumerate()
        .filter_map(|(i, a)| a.as_ref().map(|a| (i as ClientId, a)))
    {
        let total = acct.available + acct.held;
        wtr.serialize(AccountOutput {
            client: client_id,
            available: fmt_decimal(acct.available),
            held: fmt_decimal(acct.held),
            total: fmt_decimal(total),
            locked: acct.is_locked,
        })?;
    }
    wtr.flush()?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run_file(name: &str) -> String {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("testdata")
            .join(name);
        let file = std::fs::File::open(&path)
            .unwrap_or_else(|e| panic!("cannot open {}: {}", path.display(), e));
        let mut output = Vec::new();
        process(file, &mut output).unwrap();
        String::from_utf8(output).unwrap()
    }

    fn find_row<'a>(output: &'a str, client: &str) -> Option<Vec<&'a str>> {
        output
            .lines()
            .find(|l| l.starts_with(client))
            .map(|l| l.split(',').collect())
    }

    #[test]
    fn test_deposit_and_withdrawal() {
        let out = run_file("test_deposit_and_withdrawal.csv");
        let c1 = find_row(&out, "1").unwrap();
        assert_eq!(c1[1], "1.5000");
        assert_eq!(c1[2], "0.0000");
        assert_eq!(c1[3], "1.5000");
        assert_eq!(c1[4], "false");
        // client 2 withdrawal fails (insufficient funds), stays at 2.0
        let c2 = find_row(&out, "2").unwrap();
        assert_eq!(c2[1], "2.0000");
    }

    #[test]
    fn test_dispute_resolve() {
        let out = run_file("test_dispute_resolve.csv");
        let c1 = find_row(&out, "1").unwrap();
        // After resolve, funds are back to available
        assert_eq!(c1[1], "10.0000"); // available
        assert_eq!(c1[2], "0.0000"); // held
        assert_eq!(c1[3], "10.0000"); // total
        assert_eq!(c1[4], "false"); // not locked
    }

    #[test]
    fn test_dispute_chargeback_locks_account() {
        let out = run_file("test_dispute_chargeback_locks_account.csv");
        let c1 = find_row(&out, "1").unwrap();
        // After chargeback, deposit is reversed and account is locked
        assert_eq!(c1[1], "0.0000"); // available
        assert_eq!(c1[2], "0.0000"); // held
        assert_eq!(c1[3], "0.0000"); // total
        assert_eq!(c1[4], "true"); // locked
    }

    #[test]
    fn test_locked_account_ignores_transactions() {
        let out = run_file("test_locked_account_ignores_transactions.csv");
        let c1 = find_row(&out, "1").unwrap();
        // Deposit after lock should be ignored
        assert_eq!(c1[1], "0.0000");
        assert_eq!(c1[4], "true");
    }

    #[test]
    fn test_dispute_held_while_total_unchanged() {
        let out = run_file("test_dispute_held_while_total_unchanged.csv");
        let c1 = find_row(&out, "1").unwrap();
        assert_eq!(c1[1], "0.0000"); // available reduced
        assert_eq!(c1[2], "10.0000"); // held increased
        assert_eq!(c1[3], "10.0000"); // total unchanged
        assert_eq!(c1[4], "false");
    }

    #[test]
    fn test_whitespace_handling() {
        let out = run_file("test_whitespace_handling.csv");
        let c1 = find_row(&out, "1").unwrap();
        assert_eq!(c1[1], "5.0000");
    }

    #[test]
    fn test_duplicate_tx_ignored() {
        let out = run_file("test_duplicate_tx_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        // Second deposit with same tx id should be ignored
        assert_eq!(c1[1], "5.0000");
    }

    #[test]
    fn test_resolve_without_dispute_ignored() {
        let out = run_file("test_resolve_without_dispute_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        // Resolve without prior dispute is a no-op
        assert_eq!(c1[1], "10.0000");
        assert_eq!(c1[2], "0.0000");
    }

    #[test]
    fn test_chargeback_without_dispute_ignored() {
        let out = run_file("test_chargeback_without_dispute_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        // Chargeback without prior dispute is a no-op
        assert_eq!(c1[1], "10.0000");
        assert_eq!(c1[4], "false");
    }

    #[test]
    fn test_precision_four_decimal_places() {
        let out = run_file("test_precision_four_decimal_places.csv");
        let c1 = find_row(&out, "1").unwrap();
        // Input is rounded to 4 places, output shows 4 places
        assert_eq!(c1[1], "1.2346");
    }

    // --- parse errors: bad records are skipped, processing continues ---

    #[test]
    fn test_unknown_type_3_field_record_ignored() {
        // A 3-field record with an unrecognised type is a ParseTxnError::UnknownType
        let out = run_file("test_unknown_type_3_field_record_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        assert_eq!(c1[1], "10.0000");
    }

    #[test]
    fn test_unknown_type_4_field_record_ignored() {
        // A 4-field record with an unrecognised type is a ParseTxnError::UnknownType
        let out = run_file("test_unknown_type_4_field_record_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        assert_eq!(c1[1], "10.0000");
    }

    #[test]
    fn test_zero_amount_ignored() {
        // Amount of zero is rejected (ParseTxnError::NonPositiveAmount)
        let out = run_file("test_zero_amount_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        assert_eq!(c1[1], "10.0000");
    }

    #[test]
    fn test_negative_amount_ignored() {
        // Negative amount is rejected (ParseTxnError::NonPositiveAmount)
        let out = run_file("test_negative_amount_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        assert_eq!(c1[1], "10.0000");
    }

    #[test]
    fn test_invalid_record_length_ignored() {
        // A record with too few fields (not 3 or 4) is a ParseTxnError::InvalidRecord
        let out = run_file("test_invalid_record_length_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        assert_eq!(c1[1], "10.0000");
    }

    // --- withdrawal edge cases ---

    #[test]
    fn test_withdrawal_on_locked_account_ignored() {
        let out = run_file("test_withdrawal_on_locked_account_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        assert_eq!(c1[1], "0.0000"); // withdrawal ignored; available stays at 0
        assert_eq!(c1[4], "true");
    }

    #[test]
    fn test_duplicate_withdrawal_tx_ignored() {
        // A withdrawal whose tx id was already used is rejected
        let out = run_file("test_duplicate_withdrawal_tx_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        assert_eq!(c1[1], "7.0000"); // only first withdrawal applied
    }

    // --- dispute edge cases ---

    #[test]
    fn test_dispute_unknown_tx_ignored() {
        let out = run_file("test_dispute_unknown_tx_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        assert_eq!(c1[1], "10.0000");
        assert_eq!(c1[2], "0.0000");
    }

    #[test]
    fn test_dispute_client_mismatch_ignored() {
        // Client 2 tries to dispute a transaction that belongs to client 1
        let out = run_file("test_dispute_client_mismatch_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        assert_eq!(c1[1], "10.0000");
        assert_eq!(c1[2], "0.0000");
    }

    #[test]
    fn test_double_dispute_ignored() {
        // Disputing an already-disputed transaction is a no-op
        let out = run_file("test_double_dispute_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        assert_eq!(c1[1], "0.0000"); // available
        assert_eq!(c1[2], "10.0000"); // held (not doubled)
        assert_eq!(c1[3], "10.0000"); // total
    }

    #[test]
    fn test_dispute_on_locked_account_ignored() {
        // tx1 is charged back (locking the account); a subsequent dispute of tx2 is skipped
        let out = run_file("test_dispute_on_locked_account_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        // After chargeback of tx1: available=5, held=0, locked=true
        // Dispute of tx2 is ignored
        assert_eq!(c1[1], "5.0000");
        assert_eq!(c1[2], "0.0000");
        assert_eq!(c1[3], "5.0000");
        assert_eq!(c1[4], "true");
    }

    #[test]
    fn test_dispute_withdrawal() {
        // Disputing a withdrawal increases held (obligation to reverse); available is unchanged
        let out = run_file("test_dispute_withdrawal.csv");
        let c1 = find_row(&out, "1").unwrap();
        assert_eq!(c1[1], "7.0000"); // available: unchanged from after-withdrawal value
        assert_eq!(c1[2], "3.0000"); // held: obligation to reverse
        assert_eq!(c1[3], "10.0000"); // total: available + held
    }

    // --- resolve edge cases ---

    #[test]
    fn test_resolve_unknown_tx_ignored() {
        let out = run_file("test_resolve_unknown_tx_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        // tx 99 is unknown; tx 1 remains disputed
        assert_eq!(c1[1], "0.0000");
        assert_eq!(c1[2], "10.0000");
    }

    #[test]
    fn test_resolve_client_mismatch_ignored() {
        let out = run_file("test_resolve_client_mismatch_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        // Client mismatch; tx 1 remains disputed
        assert_eq!(c1[1], "0.0000");
        assert_eq!(c1[2], "10.0000");
    }

    #[test]
    fn test_resolve_on_locked_account_ignored() {
        // tx1 and tx2 are both disputed; chargebacking tx1 locks the account;
        // the subsequent resolve of tx2 is skipped
        let out = run_file("test_resolve_on_locked_account_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        // After chargeback of tx1: held=5 (tx2 still held), locked=true
        assert_eq!(c1[1], "0.0000");
        assert_eq!(c1[2], "5.0000");
        assert_eq!(c1[3], "5.0000");
        assert_eq!(c1[4], "true");
    }

    #[test]
    fn test_resolve_disputed_withdrawal() {
        // Resolving a disputed withdrawal means the withdrawal stands: held is released,
        // available is unchanged
        let out = run_file("test_resolve_disputed_withdrawal.csv");
        let c1 = find_row(&out, "1").unwrap();
        assert_eq!(c1[1], "7.0000"); // available: withdrawal stands
        assert_eq!(c1[2], "0.0000"); // held: released
        assert_eq!(c1[3], "7.0000"); // total
        assert_eq!(c1[4], "false");
    }

    // --- chargeback edge cases ---

    #[test]
    fn test_chargeback_unknown_tx_ignored() {
        let out = run_file("test_chargeback_unknown_tx_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        // tx 99 is unknown; tx 1 remains disputed and account is not locked
        assert_eq!(c1[1], "0.0000");
        assert_eq!(c1[2], "10.0000");
        assert_eq!(c1[4], "false");
    }

    #[test]
    fn test_chargeback_client_mismatch_ignored() {
        let out = run_file("test_chargeback_client_mismatch_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        // Client mismatch; tx 1 remains disputed and account is not locked
        assert_eq!(c1[1], "0.0000");
        assert_eq!(c1[2], "10.0000");
        assert_eq!(c1[4], "false");
    }

    #[test]
    fn test_chargeback_on_locked_account_ignored() {
        // tx1 and tx2 are both disputed; chargebacking tx1 locks the account;
        // the subsequent chargeback of tx2 is skipped
        let out = run_file("test_chargeback_on_locked_account_ignored.csv");
        let c1 = find_row(&out, "1").unwrap();
        // After chargeback of tx1: held=5 (tx2 still held), locked=true
        assert_eq!(c1[1], "0.0000");
        assert_eq!(c1[2], "5.0000");
        assert_eq!(c1[3], "5.0000");
        assert_eq!(c1[4], "true");
    }

    #[test]
    fn test_chargeback_disputed_withdrawal() {
        // Chargebacking a disputed withdrawal reverses it: funds return to available
        let out = run_file("test_chargeback_disputed_withdrawal.csv");
        let c1 = find_row(&out, "1").unwrap();
        assert_eq!(c1[1], "10.0000"); // available: withdrawal reversed
        assert_eq!(c1[2], "0.0000"); // held: released
        assert_eq!(c1[3], "10.0000"); // total
        assert_eq!(c1[4], "true"); // locked
    }

    // --- multi-client tests ---

    #[test]
    fn test_multi_client_independent() {
        // Three clients with completely separate transactions; each account is correct
        let out = run_file("test_multi_client_independent.csv");
        let c1 = find_row(&out, "1").unwrap();
        let c2 = find_row(&out, "2").unwrap();
        let c3 = find_row(&out, "3").unwrap();
        assert_eq!(c1[1], "7.0000");
        assert_eq!(c2[1], "15.0000");
        assert_eq!(c3[1], "20.0000");
        assert_eq!(c1[4], "false");
        assert_eq!(c2[4], "false");
        assert_eq!(c3[4], "false");
    }

    #[test]
    fn test_multi_client_interleaved() {
        // Transactions for multiple clients arrive interleaved; each account settles correctly
        let out = run_file("test_multi_client_interleaved.csv");
        let c1 = find_row(&out, "1").unwrap();
        let c2 = find_row(&out, "2").unwrap();
        let c3 = find_row(&out, "3").unwrap();
        assert_eq!(c1[1], "13.0000"); // 10 - 2 + 5
        assert_eq!(c2[1], "12.0000"); // 20 - 8
        assert_eq!(c3[1], "11.0000"); // 15 - 4
    }

    #[test]
    fn test_multi_client_dispute_isolation() {
        // Disputing one client's transaction does not affect other clients' balances
        let out = run_file("test_multi_client_dispute_isolation.csv");
        let c1 = find_row(&out, "1").unwrap();
        let c2 = find_row(&out, "2").unwrap();
        let c3 = find_row(&out, "3").unwrap();
        assert_eq!(c1[1], "0.0000");  // available: funds moved to held
        assert_eq!(c1[2], "10.0000"); // held
        assert_eq!(c2[1], "20.0000"); // client 2 unaffected
        assert_eq!(c2[2], "0.0000");
        assert_eq!(c3[1], "30.0000"); // client 3 unaffected
        assert_eq!(c3[2], "0.0000");
    }

    #[test]
    fn test_multi_client_chargeback_isolation() {
        // A chargeback that locks one account does not affect other accounts
        let out = run_file("test_multi_client_chargeback_isolation.csv");
        let c1 = find_row(&out, "1").unwrap();
        let c2 = find_row(&out, "2").unwrap();
        let c3 = find_row(&out, "3").unwrap();
        assert_eq!(c1[1], "0.0000"); // available: deposit reversed
        assert_eq!(c1[2], "0.0000"); // held: cleared
        assert_eq!(c1[4], "true");   // locked
        assert_eq!(c2[1], "25.0000"); // 20 + 5 deposit; unaffected by client 1
        assert_eq!(c2[4], "false");
        assert_eq!(c3[1], "20.0000"); // 30 - 10 withdrawal; unaffected by client 1
        assert_eq!(c3[4], "false");
    }

    #[test]
    fn test_client_id_boundaries() {
        // Client IDs 0 and 65535 are the extremes of u16; both must be handled correctly
        let out = run_file("test_client_id_boundaries.csv");
        let c0 = find_row(&out, "0").unwrap();
        let c_max = find_row(&out, "65535").unwrap();
        assert_eq!(c0[1], "3.0000");  // 5 - 2
        assert_eq!(c_max[1], "13.0000"); // 10 + 3
    }

    #[test]
    fn test_global_tx_id_uniqueness() {
        // Transaction IDs are globally unique; client 2 cannot reuse tx 1 from client 1
        let out = run_file("test_global_tx_id_uniqueness.csv");
        let c1 = find_row(&out, "1").unwrap();
        let c2 = find_row(&out, "2").unwrap();
        assert_eq!(c1[1], "10.0000"); // client 1's deposit accepted
        assert_eq!(c2[1], "15.0000"); // only the tx 2 deposit accepted; tx 1 rejected as duplicate
    }

    #[test]
    fn test_multi_client_dispute_resolve() {
        // Resolving a dispute for one client does not affect other clients
        let out = run_file("test_multi_client_dispute_resolve.csv");
        let c1 = find_row(&out, "1").unwrap();
        let c2 = find_row(&out, "2").unwrap();
        let c3 = find_row(&out, "3").unwrap();
        assert_eq!(c1[1], "10.0000"); // untouched
        assert_eq!(c2[1], "20.0000"); // funds returned after resolve
        assert_eq!(c2[2], "0.0000");  // held cleared
        assert_eq!(c3[1], "30.0000"); // untouched
    }

    #[test]
    fn test_multi_client_mixed_disputes() {
        // Client 1 is charged back (locked), client 2's dispute is resolved; client 3 untouched
        let out = run_file("test_multi_client_mixed_disputes.csv");
        let c1 = find_row(&out, "1").unwrap();
        let c2 = find_row(&out, "2").unwrap();
        let c3 = find_row(&out, "3").unwrap();
        assert_eq!(c1[1], "0.0000"); // deposit reversed
        assert_eq!(c1[2], "0.0000");
        assert_eq!(c1[4], "true");   // locked
        assert_eq!(c2[1], "20.0000"); // funds returned after resolve
        assert_eq!(c2[2], "0.0000");
        assert_eq!(c2[4], "false");
        assert_eq!(c3[1], "30.0000"); // completely unaffected
        assert_eq!(c3[4], "false");
    }
}
