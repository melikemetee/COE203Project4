from cleaner import run_cleaning_pipeline
from db_loader import load_to_sqlite
from plots import generate_plots
from alerts import SqlAlertRepository, print_alerts, quality_alerts


def main() -> None:
    print("Step 1/3: Running vectorized data cleaning pipeline...")
    cleaned_df, steps = run_cleaning_pipeline()
    print(f"Cleaning finished: {len(cleaned_df):,} rows, {len(cleaned_df.columns)} columns, {len(steps)} steps.")

    print("Step 2/3: Loading cleaned records into SQLite...")
    db_rows = load_to_sqlite()
    print(f"SQLite updated: {db_rows:,} rows in 'transactions' table.")

    print("Step 3/3: Generating analytics and anomaly plots...")
    plot_paths = generate_plots()
    for name, path in plot_paths.items():
        print(f"  - {name}: {path}")

    print("Alerts for the cleaned data:")
    print_alerts(quality_alerts(SqlAlertRepository("data/transactions.db")))
    print("Full pipeline completed successfully.")


if __name__ == "__main__":
    main()
