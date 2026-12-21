# databroom/cli/commands.py

import typer
from typing import Optional, Annotated, List
from databroom.core import custom
from .config import CLEANING_OPERATIONS, MESSAGES
from .console import make_console
from .operations import OperationApplier
from .utils import (
    validate_input_file,
    validate_output_file,
    validate_engine,
    load_dataframe,
    show_engine_info,
    show_fallback_notice,
    save_input_as_parquet,
    save_dataframe,
    generate_and_save_code,
    show_dataframe_info,
    show_processing_summary,
    apply_steps,
    register_datasets,
)

console = make_console()


def clean_command(
    # Input
    input_file: Annotated[str, typer.Argument(help="[bold cyan]Input file path[/bold cyan] ([green]CSV, Excel, "
                                                   "JSON[/green])")],

    # Output Options
    output_file: Annotated[Optional[str], typer.Option("--output-file", "-o",
                                                      help=r"[bold blue]\[OUTPUT][/bold blue] Output file path for "
                                                           r"cleaned data")] = None,
    output_code: Annotated[Optional[str], typer.Option("--output-code", "-c",
                                                      help=r"[bold blue]\[OUTPUT][/bold blue] Output file path for "
                                                           r"generated code")] = None,
    lang: Annotated[str, typer.Option("--lang", "-l",
                                     help=r"[bold blue]\[OUTPUT][/bold blue] Code language: [green]py[/green] "
                                          r"(Databroom), [green]pandas[/green], [green]polars[/green], "
                                          r"[green]r[/green], [green]sql[/green] (SQL Server)")] = "py",
    allow_partial_code: Annotated[bool, typer.Option("--allow-partial-code",
                                                     help=r"[bold blue]\[OUTPUT][/bold blue] Write the script even if "
                                                          r"some steps cannot be translated (an explicit stop is "
                                                          r"inserted at those steps)")] = False,
    pipeline_file: Annotated[Optional[str], typer.Option("--pipeline-file",
                                                        help=r"[bold blue]\[OUTPUT][/bold blue] Path to save the "
                                                             r"cleaning pipeline as JSON for reuse. This allows you to "
                                                             r"save the sequence of operations applied to your data, "
                                                             r"which can be loaded and executed later using the 'run' "
                                                             r"command.")] = None,



    # Engine Options
    engine: Annotated[str, typer.Option("--engine", "-e",
                                       help=r"[bold magenta]\[ENGINE][/bold magenta] DataFrame engine: "
                                            r"[green]auto[/green] (pick from file size), [green]pandas[/green] or "
                                            r"[green]polars[/green]")] = "auto",
    polars_threshold_mb: Annotated[Optional[float], typer.Option("--polars-threshold-mb",
                                                                help=r"[bold magenta]\[ENGINE][/bold magenta] File "
                                                                     r"size (MB) from which auto mode uses polars "
                                                                     r"[dim]default: 50[/dim]")] = None,
    save_parquet: Annotated[bool, typer.Option("--save-parquet",
                                              help=r"[bold magenta]\[ENGINE][/bold magenta] Also save the input data "
                                                   r"as Parquet for faster future loads")] = False,
    parquet_path: Annotated[Optional[str], typer.Option("--parquet-path",
                                                       help=r"[bold magenta]\[ENGINE][/bold magenta] Where "
                                                            r"--save-parquet writes [dim]default: input name with "
                                                            r".parquet[/dim]")] = None,
    # Behavior Options
    verbose: Annotated[bool, typer.Option("--verbose", "-v",
                                         help=r"[bold yellow]\[BEHAVIOR][/bold yellow] Show detailed processing "
                                              r"information")] = False,
    quiet: Annotated[bool, typer.Option("--quiet", "-q",
                                       help=r"[bold yellow]\[BEHAVIOR][/bold yellow] Suppress non-essential "
                                            r"output")] = False,
    show_info: Annotated[bool, typer.Option("--info",
                                           help=r"[bold yellow]\[BEHAVIOR][/bold yellow] Show DataFrame information "
                                                r"before and after processing")] = False,

    # Catalog operations, datasets and I/O
    steps: Annotated[Optional[List[str]], typer.Option("--step",
                                                     help=r"[bold green]\[CATALOG][/bold green] Operation to apply, "
                                                          r"repeatable: [cyan]name[/cyan] or [cyan]'name={\"param\": "
                                                          r"value}'[/cyan] (see 'databroom list')")] = None,
    datasets: Annotated[Optional[List[str]], typer.Option("--dataset",
                                                        help=r"[bold green]\[CATALOG][/bold green] Named dataset for "
                                                             r"joins / reconciliation / referential checks, "
                                                             r"repeatable: [cyan]alias=path[/cyan]")] = None,
    trust_pickle: Annotated[bool, typer.Option("--trust-pickle",
                                              help=r"[bold red]\[SECURITY][/bold red] Allow reading .pkl files (only "
                                                   r"for files you trust: unpickling can execute code)")] = False,
    to_clipboard: Annotated[bool, typer.Option("--to-clipboard",
                                              help=r"[bold blue]\[OUTPUT][/bold blue] Copy the result to the clipboard "
                                                   r"(tab separated)")] = False,

    # NEW SIMPLIFIED CLEANING OPERATIONS
    clean_all: Annotated[bool, typer.Option("--clean-all",
                                           help=r"[bold green]\[SMART CLEAN][/bold green] Clean everything: columns + "
                                                r"rows with all operations enabled")] = False,
    clean_columns: Annotated[bool, typer.Option("--clean-columns",
                                               help=r"[bold green]\[SMART CLEAN][/bold green] Clean column names: "
                                                    r"snake_case + remove accents + remove empty")] = False,
    clean_rows: Annotated[bool, typer.Option("--clean-rows",
                                            help=r"[bold green]\[SMART CLEAN][/bold green] Clean row data: snake_case "
                                                 r"+ remove accents + remove empty")] = False,

    # ADVANCED COLUMN OPTIONS
    no_snakecase_cols: Annotated[bool, typer.Option("--no-snakecase-cols",
                                                    help=r"[bold red]\[ADVANCED][/bold red] Disable snake_case "
                                                         r"conversion for column names")] = False,
    no_remove_accents_cols: Annotated[bool, typer.Option("--no-remove-accents-cols",
                                                        help=r"[bold red]\[ADVANCED][/bold red] Keep accents in column "
                                                             r"names")] = False,
    no_remove_empty_cols: Annotated[bool, typer.Option("--no-remove-empty-cols",
                                                      help=r"[bold red]\[ADVANCED][/bold red] Keep empty "
                                                           r"columns")] = False,

    # ADVANCED ROW OPTIONS
    no_clean_text: Annotated[bool, typer.Option("--no-clean-text",
                                               help=r"[bold red]\[ADVANCED][/bold red] Disable text cleaning in row "
                                                    r"values")] = False,
    no_remove_accents_vals: Annotated[bool, typer.Option("--no-remove-accents-vals",
                                                        help=r"[bold red]\[ADVANCED][/bold red] Keep accents in text "
                                                             r"values")] = False,
    no_snakecase: Annotated[bool, typer.Option("--no-snakecase",
                                              help=r"[bold red]\[ADVANCED][/bold red] Keep original text case and "
                                                   r"spaces (no snake_case)")] = False,
    no_remove_empty_rows: Annotated[bool, typer.Option("--no-remove-empty-rows",
                                                      help=r"[bold red]\[ADVANCED][/bold red] Keep empty "
                                                           r"rows")] = False,

    # LEGACY OPERATIONS (for backward compatibility)
    remove_empty_cols: Annotated[bool, typer.Option("--remove-empty-cols",
                                                   help=r"[bold yellow]\[LEGACY][/bold yellow] Legacy: Remove empty "
                                                        r"columns (use --clean-columns instead)")] = False,
    remove_empty_rows: Annotated[bool, typer.Option("--remove-empty-rows",
                                                   help=r"[bold yellow]\[LEGACY][/bold yellow] Legacy: Remove empty "
                                                        r"rows (use --clean-rows instead)")] = False,
    standardize_column_names: Annotated[bool, typer.Option("--standardize-column-names",
                                                          help=r"[bold yellow]\[LEGACY][/bold yellow] Legacy: "
                                                               r"snake_case columns (use --clean-columns "
                                                               r"instead)")] = False,
    normalize_column_names: Annotated[bool, typer.Option("--normalize-column-names",
                                                        help=r"[bold yellow]\[LEGACY][/bold yellow] Legacy: "
                                                             r"Remove accents from columns (use "
                                                             r"--clean-columns instead)")] = False,
    normalize_values: Annotated[bool, typer.Option("--normalize-values",
                                                  help=r"[bold yellow]\[LEGACY][/bold yellow] Legacy: Remove accents "
                                                       r"from values (use --clean-rows instead)")] = False,
    standardize_values: Annotated[bool, typer.Option("--standardize-values",
                                                    help=r"[bold yellow]\[LEGACY][/bold yellow] Legacy: Clean text "
                                                         r"values (use --clean-rows instead)")] = False,
    promote_headers: Annotated[bool, typer.Option("--promote-headers",
                                                 help=r"[bold green]\[NEW][/bold green] Promote first row to become "
                                                      r"column headers and remove it")] = False,

    # STRUCTURE & COLUMN MANAGEMENT
    rename_column: Annotated[bool, typer.Option("--rename-column",
                                                help=r"[bold cyan]\[STRUCTURE][/bold cyan] Rename a column to a new "
                                                     r"label")] = False,
    rename_column_old: Annotated[Optional[str], typer.Option("--rename-column-old",
                                                             help=r"[bold cyan]\[STRUCTURE][/bold cyan] Existing "
                                                                  r"column name to rename")] = None,
    rename_column_new: Annotated[Optional[str], typer.Option("--rename-column-new",
                                                             help=r"[bold cyan]\[STRUCTURE][/bold cyan] Target column "
                                                                  r"name")] = None,

    reorder_columns: Annotated[bool, typer.Option("--reorder-columns",
                                                  help=r"[bold cyan]\[STRUCTURE][/bold cyan] Reorder columns; "
                                                       r"unspecified columns stay at the end")] = False,
    reorder_columns_list: Annotated[Optional[str], typer.Option("--reorder-columns-list",
                                                                help=r"[bold cyan]\[STRUCTURE][/bold cyan] "
                                                                     r"Comma-separated list describing the desired "
                                                                     r"leading column order")] = None,

    drop_columns: Annotated[bool, typer.Option("--drop-columns",
                                               help=r"[bold cyan]\[STRUCTURE][/bold cyan] Drop selected "
                                                    r"columns")] = False,
    drop_columns_list: Annotated[Optional[str], typer.Option("--drop-columns-list",
                                                             help=r"[bold cyan]\[STRUCTURE][/bold cyan] "
                                                                  r"Comma-separated list of columns to drop")] = None,

    keep_columns: Annotated[bool, typer.Option("--keep-columns",
                                               help=r"[bold cyan]\[STRUCTURE][/bold cyan] Keep only the listed columns "
                                                    r"in order")] = False,
    keep_columns_list: Annotated[Optional[str], typer.Option("--keep-columns-list",
                                                             help=r"[bold cyan]\[STRUCTURE][/bold cyan] "
                                                                  r"Comma-separated list of columns to retain")] = None,

    # PARAMETERS
    empty_threshold: Annotated[float, typer.Option("--empty-threshold",
                                                  help=r"[bold blue]\[PARAMS][/bold blue] Minimum share of filled "
                                                       r"values to keep a column or a row (--clean-*, "
                                                       r"--remove-empty-*): with 0.9, more than 10% missing removes it "
                                                       r"[dim]default: 0.9[/dim]")] = 0.9,
    remove_empty_cols_threshold: Annotated[Optional[float], typer.Option("--remove-empty-cols-threshold",
                                                              help=r"[bold yellow]\[LEGACY PARAMS][/bold yellow] "
                                                                   r"Legacy parameter (use --empty-threshold "
                                                                   r"instead)")] = None,
    promote_headers_row_index: Annotated[int, typer.Option("--promote-headers-row-index",
                                                          help=r"[bold blue]\[PARAMS][/bold blue] Row index to promote "
                                                               r"as headers (0=first row) [dim]default: 0[/dim]")] = 0,
    promote_headers_drop_row: Annotated[bool, typer.Option("--promote-headers-drop-row/--promote-headers-keep-row",
                                                          help=r"[bold blue]\[PARAMS][/bold blue] Drop the promoted "
                                                               r"row after setting as headers [dim]default: drop "
                                                               r"(True)[/dim]")] = True
):
    """
    [bold]Clean DataFrame with smart operations and generate executable code.[/bold]

    [green]QUICK START:[/green]
    • [blue]--clean-all[/blue]     → Does everything (recommended for most cases)
    • [blue]--clean-columns[/blue] → Only clean column names (snake_case + remove accents + remove empty)
    • [blue]--clean-rows[/blue]    → Only clean row data (snake_case + remove accents + remove empty)

    [green]ADVANCED:[/green] Use --no-* flags to disable specific operations:
    • [red]--no-snakecase[/red]         → Keep original text case and spaces (rows)
    • [red]--no-snakecase-cols[/red]    → Keep original column name case and spaces
    • [red]--no-remove-accents-vals[/red] → Keep accents in text values
    • [red]--no-remove-empty-cols[/red]   → Keep empty columns

    [green]OUTPUT:[/green] Use [blue]--output-file[/blue] to save cleaned data, [blue]--output-code[/blue]
    to generate Python/R scripts that reproduce the cleaning pipeline, and [blue]--pipeline-file[/blue]
    to save the cleaning pipeline as JSON for reuse.



    [dim]Legacy individual operations (--remove-empty-cols, etc.) still work but --clean-* is recommended.[/dim]
    """

    # Initial validations
    if not validate_input_file(input_file):
        raise typer.Exit(1)

    if not validate_engine(engine):
        raise typer.Exit(1)

    if output_file and not validate_output_file(output_file):
        raise typer.Exit(1)

    if not output_file and not output_code:
        console.print("No output specified. Use --output-file or --output-code", style="yellow")
        console.print("Processing will continue but results won't be saved.", style="dim")

    # Load data
    if verbose:
        console.print(f"Loading data from: {input_file}")

    janitor = load_dataframe(input_file, engine=engine, polars_threshold_mb=polars_threshold_mb,
                             trust_pickle=trust_pickle)
    if janitor is None:
        raise typer.Exit(1)
    if not register_datasets(janitor, datasets, trust_pickle):
        raise typer.Exit(1)

    if (verbose or show_info) and not quiet:
        show_engine_info(janitor)
    # Always shown (even with --quiet): the user should know a temp Parquet was created
    show_fallback_notice(janitor, input_file)

    if save_parquet:
        save_input_as_parquet(janitor, input_file, parquet_path)

    # Show initial info if requested
    if show_info and not quiet:
        show_dataframe_info(janitor.get_df(), "Original DataFrame")

    # Handle new smart operations first
    if clean_all or clean_columns or clean_rows:
        # Use new smart operations
        if verbose:
            selected_ops = []
            if clean_all:
                selected_ops.append('clean_all')
            if clean_columns:
                selected_ops.append('clean_columns')
            if clean_rows:
                selected_ops.append('clean_rows')
            console.print(f"Smart operations: {selected_ops}")
            console.print(f"Parameters: empty_threshold={empty_threshold}")

        # Apply smart operations
        if clean_all:
            janitor.clean_all(empty_threshold=empty_threshold)
        else:
            if clean_columns:
                janitor.clean_columns(
                    remove_empty=not no_remove_empty_cols,
                    empty_threshold=empty_threshold,
                    snake_case=not no_snakecase_cols,
                    remove_accents=not no_remove_accents_cols
                )
            if clean_rows:
                janitor.clean_rows(
                    remove_empty=not no_remove_empty_rows,
                    clean_text=not no_clean_text,
                    remove_accents=not no_remove_accents_vals,
                    snakecase=not no_snakecase,
                    empty_threshold=empty_threshold
                )

        operations_applied = True

    else:
        # Fallback to legacy operations
        operation_flags = {
            'remove_empty_cols': remove_empty_cols,
            'remove_empty_rows': remove_empty_rows,
            'standardize_column_names': standardize_column_names,
            'normalize_column_names': normalize_column_names,
            'normalize_values': normalize_values,
            'standardize_values': standardize_values,
            'promote_headers': promote_headers,
            'rename_column': rename_column,
            'reorder_columns': reorder_columns,
            'drop_columns': drop_columns,
            'keep_columns': keep_columns
        }

        operation_params = {
            'remove_empty_cols_threshold': remove_empty_cols_threshold,
            'threshold': empty_threshold,
            'promote_headers_row_index': promote_headers_row_index,
            'promote_headers_drop_promoted_row': promote_headers_drop_row,
            'rename_column_old': rename_column_old,
            'rename_column_new': rename_column_new,
            'reorder_columns_columns': reorder_columns_list,
            'drop_columns_columns': drop_columns_list,
            'keep_columns_columns': keep_columns_list
        }

        if verbose:
            selected_ops = [op for op, enabled in operation_flags.items() if enabled]
            console.print(f"Legacy operations: {selected_ops}")
            if operation_params:
                console.print(f"Parameters: {operation_params}")

        # Apply legacy operations
        applier = OperationApplier(janitor, verbose=verbose)
        if any(operation_flags.values()) or not steps:  # with only --step there is nothing to report missing
            operations_applied = applier.apply_operations(operation_flags, operation_params)

    if steps:
        if verbose:
            console.print(f"Catalog steps: {steps}")
        if not apply_steps(janitor, steps, verbose=verbose):
            raise typer.Exit(1)
    operations_applied = len(janitor.get_history()) > 0

    if not operations_applied and not quiet:
        console.print(MESSAGES['no_operations'], style="yellow")

    success = True

    # Save pipeline if requested
    if pipeline_file:
        if verbose:
            console.print(f"Saving pipeline to: {pipeline_file}")

        success_pipeline = janitor.save_pipeline(pipeline_file)

        if success_pipeline:
            if not quiet:
                console.print(f"Pipeline saved successfully to: {pipeline_file}", style="green")
                if operations_applied:
                    console.print(f"Pipeline contains {len(janitor.get_history())} operations", style="blue")
        else:
            console.print(f"Failed to save pipeline to: {pipeline_file}", style="red")
            success = False

    if show_info and not quiet:
        show_dataframe_info(janitor.get_df(), "Cleaned DataFrame")

    # Save cleaned data
    if output_file:
        if not save_dataframe(janitor.get_df(), output_file):
            success = False

    if to_clipboard:
        try:
            janitor.to_clipboard()
            if not quiet:
                console.print("Result copied to the clipboard", style="green")
        except ValueError as e:
            console.print(str(e), style="red")
            success = False

    # Generate and save code
    if output_code and operations_applied:
        if not generate_and_save_code(janitor, output_code, lang, data_file=input_file,
                                      strict=not allow_partial_code):
            success = False

    # Show summary
    if operations_applied and not quiet:
        if 'applier' in locals() and not steps:
            summary = applier.get_summary()
            show_processing_summary(summary)
        else:
            console.print("Operations completed successfully", style="green")

    # Final message
    if not quiet:
        if success and (output_file or output_code):
            console.print(MESSAGES['success'], style="green bold")
        elif operations_applied:
            console.print("Processing completed (no output files specified)", style="green")

    # Exit code
    raise typer.Exit(0 if success else 1)


def run_command(
    # Input
    input_file: Annotated[str, typer.Argument(help="[bold cyan]Input file path[/bold cyan] ([green]CSV, Excel, "
                                                   "JSON[/green])")],
    pipeline_file: Annotated[str, typer.Argument(help="[bold cyan]Pipeline JSON file path[/bold cyan]")],

    # Output Options
    output_file: Annotated[Optional[str], typer.Option("--output-file", "-o",
                                                      help=r"[bold blue]\[OUTPUT][/bold blue] Output file path for "
                                                           r"processed data")] = None,
    output_code: Annotated[Optional[str], typer.Option("--output-code", "-c",
                                                      help=r"[bold blue]\[OUTPUT][/bold blue] Output file path for "
                                                           r"generated code")] = None,
    lang: Annotated[str, typer.Option("--lang", "-l",
                                     help=r"[bold blue]\[OUTPUT][/bold blue] Code language: [green]py[/green] "
                                          r"(Databroom), [green]pandas[/green], [green]polars[/green], "
                                          r"[green]r[/green], [green]sql[/green] (SQL Server)")] = "py",
    allow_partial_code: Annotated[bool, typer.Option("--allow-partial-code",
                                                     help=r"[bold blue]\[OUTPUT][/bold blue] Write the script even if "
                                                          r"some steps cannot be translated (an explicit stop is "
                                                          r"inserted at those steps)")] = False,


    # Engine Options
    engine: Annotated[str, typer.Option("--engine", "-e",
                                       help=r"[bold magenta]\[ENGINE][/bold magenta] DataFrame engine: "
                                            r"[green]auto[/green] (pick from file size), [green]pandas[/green] or "
                                            r"[green]polars[/green]")] = "auto",
    polars_threshold_mb: Annotated[Optional[float], typer.Option("--polars-threshold-mb",
                                                                help=r"[bold magenta]\[ENGINE][/bold magenta] File "
                                                                     r"size (MB) from which auto mode uses polars "
                                                                     r"[dim]default: 50[/dim]")] = None,
    save_parquet: Annotated[bool, typer.Option("--save-parquet",
                                              help=r"[bold magenta]\[ENGINE][/bold magenta] Also save the input data "
                                                   r"as Parquet for faster future loads")] = False,
    parquet_path: Annotated[Optional[str], typer.Option("--parquet-path",
                                                       help=r"[bold magenta]\[ENGINE][/bold magenta] Where "
                                                            r"--save-parquet writes [dim]default: input name with "
                                                            r".parquet[/dim]")] = None,
    # Behavior Options
    verbose: Annotated[bool, typer.Option("--verbose", "-v",
                                         help=r"[bold yellow]\[BEHAVIOR][/bold yellow] Show detailed processing "
                                              r"information")] = False,
    quiet: Annotated[bool, typer.Option("--quiet", "-q",
                                       help=r"[bold yellow]\[BEHAVIOR][/bold yellow] Suppress non-essential "
                                            r"output")] = False,
    show_info: Annotated[bool, typer.Option("--info",
                                           help=r"[bold yellow]\[BEHAVIOR][/bold yellow] Show DataFrame information "
                                                r"before and after processing")] = False,
    datasets: Annotated[Optional[List[str]], typer.Option("--dataset",
                                                        help=r"[bold green]\[CATALOG][/bold green] Named dataset used "
                                                             r"by the pipeline, repeatable: [cyan]alias=path[/cyan] "
                                                             r"(overrides the path saved in the pipeline)")] = None,
    trust_pickle: Annotated[bool, typer.Option("--trust-pickle",
                                              help=r"[bold red]\[SECURITY][/bold red] Allow reading .pkl files (only "
                                                   r"for files you trust)")] = False,
    trust_code: Annotated[bool, typer.Option("--trust-code",
                                            help=r"[bold red]\[SECURITY][/bold red] Run the Python functions written "
                                                 r"by a user that the pipeline carries (only after reviewing them: "
                                                 r"they can do anything you can do)")] = False,
):
    """
    [bold]Run a saved cleaning pipeline on DataFrame and generate executable code.[/bold]

    Load a previously saved pipeline JSON file and apply all operations to the input data.
    This allows you to reproduce cleaning workflows consistently across different datasets.

    [green]USAGE:[/green]
    • Load input data and pipeline, then apply all operations in sequence
    • Generate code that reproduces the exact cleaning pipeline
    • Save the processed data to various formats

    [green]OUTPUT:[/green] Use [blue]--output-file[/blue] to save processed data and [blue]--output-code[/blue]
    to generate Python/R scripts that reproduce the pipeline.

    [dim]The pipeline file should be a JSON file saved from a previous cleaning session.[/dim]
    """

    # Initial validations
    if not validate_input_file(input_file):
        raise typer.Exit(1)

    if not validate_engine(engine):
        raise typer.Exit(1)

    # Validate pipeline file
    if not validate_input_file(pipeline_file):
        raise typer.Exit(1)

    if output_file and not validate_output_file(output_file):
        raise typer.Exit(1)

    if not output_file and not output_code:
        console.print("No output specified. Use --output-file or --output-code", style="yellow")
        console.print("Processing will continue but results won't be saved.", style="dim")

    # Load data
    if verbose:
        console.print(f"Loading data from: {input_file}")

    janitor = load_dataframe(input_file, engine=engine, polars_threshold_mb=polars_threshold_mb,
                             trust_pickle=trust_pickle)
    if janitor is None:
        raise typer.Exit(1)
    if not register_datasets(janitor, datasets, trust_pickle):
        raise typer.Exit(1)

    if (verbose or show_info) and not quiet:
        show_engine_info(janitor)
    # Always shown (even with --quiet): the user should know a temp Parquet was created
    show_fallback_notice(janitor, input_file)

    if save_parquet:
        save_input_as_parquet(janitor, input_file, parquet_path)

    # Show initial info if requested
    if show_info and not quiet:
        show_dataframe_info(janitor.get_df(), "Original DataFrame")

    # Load and execute pipeline
    if verbose:
        console.print(f"Loading pipeline from: {pipeline_file}")

    try:
        loaded_history = janitor.load_pipeline(pipeline_file)
        if verbose:
            console.print(f"Loaded pipeline with {len(loaded_history)} operations")
            console.print("Executing pipeline operations...")
        own_code = custom.code_in_steps(loaded_history)
        if own_code and not trust_code:
            console.print("This pipeline runs Python code written by a user, which can do anything you can do:",
                          style="yellow")
            for code in own_code:
                steps = ", ".join(str(index + 1) for index in code["steps"])
                console.print(f"  {code['name']} (step {steps}, {len(code['source'].splitlines())} lines, "
                              f"SHA-256 {code['sha256'][:12]})", markup=False, highlight=False)
            console.print(f"Review it in {pipeline_file} and, if you trust it, run the command again with --trust-code",
                          style="yellow", markup=False)
            raise typer.Exit(1)
        janitor.run_pipeline(path=pipeline_file, trust_code=trust_code)
        operations_applied = len(loaded_history) > 0

    except typer.Exit:
        raise
    except Exception as e:
        console.print(f"Error executing pipeline: {e}", style="red")
        raise typer.Exit(1)

    if not operations_applied and not quiet:
        console.print("No operations found in pipeline", style="yellow")

    # Mostrar info final si se solicita
    if show_info and not quiet:
        show_dataframe_info(janitor.get_df(), "Processed DataFrame")

    # Save results
    success = True

    # Save the processed data
    if output_file:
        if not save_dataframe(janitor.get_df(), output_file):
            success = False

    # Generate and save code
    if output_code and operations_applied:
        if not generate_and_save_code(janitor, output_code, lang, data_file=input_file,
                                      strict=not allow_partial_code):
            success = False

    # Show summary
    if operations_applied and not quiet:
        console.print(f"Pipeline executed successfully with {len(loaded_history)} operations", style="green")

    # Final message
    if not quiet:
        if success and (output_file or output_code):
            console.print(MESSAGES['success'], style="green bold")
        elif operations_applied:
            console.print("Processing completed (no output files specified)", style="green")

    # Exit code
    raise typer.Exit(0 if success else 1)


def convert_command(
    input_file: Annotated[str, typer.Argument(help="[bold cyan]Input file path[/bold cyan] ([green]CSV, Excel, JSON, "
                                                   "Parquet, pickle[/green])")],
    output_file: Annotated[Optional[str], typer.Option("--output-file", "-o",
                                                      help=r"[bold blue]\[OUTPUT][/bold blue] Output .parquet path "
                                                           r"[dim]default: input name with .parquet[/dim]")] = None,
    compression: Annotated[str, typer.Option("--compression",
                                            help=r"[bold blue]\[OUTPUT][/bold blue] Parquet compression ([green]zstd, "
                                                 r"snappy, gzip, lz4, brotli, none[/green])")] = "zstd",
    engine: Annotated[str, typer.Option("--engine", "-e",
                                       help=r"[bold magenta]\[ENGINE][/bold magenta] [green]auto[/green], "
                                            r"[green]pandas[/green] or [green]polars[/green] (polars streams large "
                                            r"CSVs)")] = "auto",
    trust_pickle: Annotated[bool, typer.Option("--trust-pickle",
                                               help=r"[bold red]\[SECURITY][/bold red] Allow reading .pkl files (only "
                                                    r"for files you trust: unpickling can execute code)")] = False,
    polars_threshold_mb: Annotated[Optional[float], typer.Option("--polars-threshold-mb",
                                                                help=r"[bold magenta]\[ENGINE][/bold magenta] File "
                                                                     r"size (MB) from which auto mode uses polars "
                                                                     r"[dim]default: 50[/dim]")] = None,
    quiet: Annotated[bool, typer.Option("--quiet", "-q",
                                       help=r"[bold yellow]\[BEHAVIOR][/bold yellow] Suppress non-essential "
                                            r"output")] = False,
):
    """
    [bold]Convert a data file to Parquet[/bold] for much faster future loads.

    Parquet is columnar and compressed: it is usually several times smaller than
    CSV/JSON and loads in a fraction of the time. Large CSVs are streamed with
    polars, so they don't need to fit in memory.
    """
    from databroom.core import file_io
    from databroom.core.engine import format_size

    if not validate_input_file(input_file):
        raise typer.Exit(1)
    if not validate_engine(engine):
        raise typer.Exit(1)
    if compression.lower() not in file_io.PARQUET_COMPRESSIONS:
        console.print(f"Unsupported compression: {compression}. Use one of: "
                      f"{', '.join(file_io.PARQUET_COMPRESSIONS)}", style="red")
        raise typer.Exit(1)

    try:
        if not quiet:
            console.print(f"Converting [cyan]{input_file}[/cyan] to Parquet...")
        output = file_io.convert_to_parquet(
            input_file,
            output_file,
            engine=engine,
            compression=compression,
            threshold_mb=polars_threshold_mb,
            **({"trust_pickle": True} if trust_pickle else {}),
        )
    except Exception as e:
        console.print(f"Error converting file: {e}", style="red")
        raise typer.Exit(1)

    if not quiet:
        import os
        size_in = os.path.getsize(input_file)
        size_out = os.path.getsize(output)
        ratio = f" ({size_out / size_in:.0%} of the original)" if size_in else ""
        console.print(f"Parquet saved to: [green]{output}[/green]")
        console.print(f"Size: {format_size(size_in)} -> {format_size(size_out)}{ratio}", style="blue")
        console.print(f"Load it next time with: [green]databroom clean[/green] [cyan]{output}[/cyan] ...", style="dim")
    raise typer.Exit(0)


def _print_demo(guides, name, params):
    """Print the demo input and the result of one example."""
    import pandas as pd

    from databroom.core import engine as eng

    result = guides.run(name, params)
    before = eng.to_pandas(result.before)
    with pd.option_context("display.width", 160, "display.max_columns", 30):
        console.print("  [dim]Input[/dim]")
        console.print(before.to_string(index=False), markup=False)
        if result.error:
            console.print(f"  Error: {result.error}", style="red", markup=False)
            return
        after = eng.to_pandas(result.result)
        label = f" (dataset '{result.output}')" if result.output else ""
        console.print(f"  [dim]Result{label}[/dim]")
        console.print(after.to_string(index=False), markup=False)
        diff = guides.compare_frames(before, after, reshaped=bool(result.output))
        for line in diff.summary(before, after, colors=False):
            console.print("  - " + line, markup=False)


# Additional command to show available operations
def list_operations(
    operation: Annotated[Optional[str], typer.Argument(help="Show the parameters and an example of one "
                                                            "operation")] = None,
    category: Annotated[Optional[str], typer.Option("--category", help="Only one category (e.g. validation)")] = None,
    demo: Annotated[bool, typer.Option("--demo", help="Run the operation's examples on demo data and show "
                                                     "the input and the result")] = False,
):
    """[bold green]List the available operations grouped by category[/bold green]"""
    import json

    from rich.table import Table

    from databroom.core import guides, registry

    if operation:
        try:
            spec = registry.get(operation)
        except ValueError as e:
            console.print(str(e), style="red")
            raise typer.Exit(1)
        guide = guides.get_guide(spec.name)
        console.print(f"[bold cyan]{spec.name}[/bold cyan]  [dim]{registry.CATEGORIES[spec.category]} - "
                      f"{spec.kind}{' - preset' if spec.is_preset else ''}[/dim]")
        if guide:
            console.print(f"[bold]{guide.title}[/bold]")
            console.print(f"[bold]What it does:[/bold] {guide.what}")
            console.print(f"[bold]When to use it:[/bold] {guide.when}")
            if guide.replacement:
                console.print(f"[yellow]Deprecated: use {guide.replacement}[/yellow]")
        else:
            console.print(spec.summary)
        table = Table(show_header=True, header_style="bold magenta")
        for col in ("Parameter", "Kind", "Default", "Description"):
            table.add_column(col)
        for p in spec.params:
            default = "[red]required[/red]" if p.required else repr(p.default)
            kind = p.kind + (f" {list(p.choices)}" if p.choices else "")
            table.add_row(p.name, kind, default, guides.param_help(p))
        console.print(table)
        scenarios = [(s.label, s.params) for s in guide.scenarios] if guide else \
            ([("Example", spec.example)] if spec.example else [])
        for label, params in scenarios:
            console.print(f"\n[bold]{label}[/bold]")
            step = f"{spec.name}={json.dumps(params, ensure_ascii=False)}" if params else spec.name
            console.print(f"  databroom clean data.csv --step '{step}' -o out.csv", markup=False)
            args = ", ".join(f"{k}={v!r}" for k, v in params.items())
            console.print(f"  broom.{spec.name}({args})", markup=False)
            if demo and guide:
                _print_demo(guides, spec.name, params)
        if guide and not demo:
            console.print("\n[dim]Add --demo to run these examples on demo data, or open the GUI's "
                          "'Learn' tab to try them interactively.[/dim]")
        return

    grouped = registry.by_category()
    if category:
        if category not in grouped:
            console.print(f"Unknown category '{category}'. Use one of: {', '.join(grouped)}", style="red")
            raise typer.Exit(1)
        grouped = {category: grouped[category]}
    total = 0
    for cat, specs in grouped.items():
        table = Table(title=f"[bold magenta]{registry.CATEGORIES[cat]}[/bold magenta] [dim]({cat})[/dim]",
                      show_header=True, title_justify="left")
        table.add_column("Operation", style="cyan", no_wrap=True)
        table.add_column("Type", style="yellow")
        table.add_column("Parameters", style="green")
        table.add_column("Description")
        for spec in specs:
            kind = "preset" if spec.is_preset else ("original" if spec.legacy else "base")
            params = ", ".join(p.name + ("*" if p.required else "") for p in spec.params) or "-"
            table.add_row(spec.name, kind, params, spec.summary)
            total += 1
        console.print(table)
    console.print(f"\n[bold]{total} operations[/bold] ([dim]* required parameter[/dim]). "
                  "Details: [green]databroom list OPERATION[/green]. "
                  "Coverage of the 44-item catalog: [green]databroom catalog[/green].")
    console.print("Apply them with [green]--step[/green], e.g. "
                  "[cyan]databroom clean data.csv --step 'filter_rows={\"where\": \"amount > 0\"}' -o out.csv[/cyan]")


def catalog_command(
    check: Annotated[bool, typer.Option("--check", help="Run every example on pandas and polars and check code "
                                                        "generation for each language")] = False,
    item: Annotated[Optional[int], typer.Option("--item", help="Show one catalog item (1-44) with its example")] = None,
):
    """[bold green]Show the 44-item functional coverage catalog[/bold green]"""
    import json

    from rich.table import Table

    from databroom.core import catalog

    if item is not None:
        try:
            entry = catalog.get(item)
        except KeyError:
            console.print("Catalog items are numbered 1-44", style="red")
            raise typer.Exit(1)
        console.print(f"[bold cyan]{entry.number}. {entry.name}[/bold cyan] [dim]({entry.category})[/dim]")
        console.print(entry.purpose)
        console.print(f"Resolution: [yellow]{entry.resolution}[/yellow] - operations: {', '.join(entry.operations)}")
        if entry.note:
            console.print(f"[dim]{entry.note}[/dim]")
        for op, params in entry.steps:
            console.print(f"  --step '{op}={json.dumps(params, ensure_ascii=False, default=str)}'", markup=False)
        return

    rows = catalog.coverage() if check else [i.describe() for i in catalog.items()]
    table = Table(title="[bold magenta]Functional coverage catalog[/bold magenta]", show_header=True)
    table.add_column("#", justify="right")
    table.add_column("Category", style="cyan")
    table.add_column("Operation")
    table.add_column("Resolved by", style="green")
    if check:
        for col in ("pandas", "polars", "Py", "pandas code", "polars code", "R", "SQL"):
            table.add_column(col)
    for row in rows:
        ops = row["operations"] if isinstance(row["operations"], str) else ", ".join(row["operations"])
        cells = [str(row["number"]), row["category"], row["name"], ops]
        if check:
            def mark(value):
                if value == "ok":
                    return "[green]ok[/green]"
                if str(value).startswith("n/a"):
                    return "[dim]n/a[/dim]"
                return "[yellow]limited[/yellow]"
            cells += [mark(row[k]) for k in ("pandas_engine", "polars_engine", "python", "pandas", "polars", "r",
                                             "sql")]
        table.add_row(*cells)
    console.print(table)
    if check:
        limited = [(r["number"], lang, r[lang]) for r in rows for lang in ("r", "sql")
                   if r[lang] not in ("ok",) and not str(r[lang]).startswith("n/a")]
        for number, lang, reason in limited:
            console.print(f"  #{number} {lang}: {reason}", style="yellow")
    else:
        console.print("[dim]Use --check to run every example and verify code generation.[/dim]")


# Function for testing and debugging
def show_available_operations():
    """Debug function to show loaded operations"""
    console.print("Loaded Operations:")
    for op_name, config in CLEANING_OPERATIONS.items():
        console.print(f"  {op_name}: {config['help']}")
        if config['params']:
            for param, info in config['params'].items():
                console.print(f"    - {param}: {info['type'].__name__} = {info['default']}")


def _gui_installed() -> bool:
    """Whether Databroom GUI (the separate package ``databroom-gui``) is installed."""
    import importlib.util

    try:
        return importlib.util.find_spec("databroom_gui") is not None
    except (ImportError, ValueError):
        return False


def gui_command(
    port: Annotated[Optional[int], typer.Option("--port", "-p", help="Port of the GUI (default: the GUI's own, "
                                                                     "8765)")] = None,
    no_browser: Annotated[bool, typer.Option("--no-browser", help="Don't open the browser")] = False,
):
    """
    [bold magenta]Open Databroom GUI[/bold magenta], the visual workspace built on this package.

    Projects, a full editable table, an editable history and the code of every step in five languages. It runs on
    this computer and opens in the browser. Databroom GUI is a separate package:

        [dim]pip install "databroom\\[gui]"[/dim]   (or [dim]pip install databroom-gui[/dim])

    [bold cyan]Examples:[/bold cyan]

        [green]databroom gui[/green]
        [green]databroom gui[/green] [blue]--port 8800[/blue] [red]--no-browser[/red]

    Until 0.9 this command opened a Streamlit interface, retired in 1.0: see docs/migrating-from-streamlit.md.
    """
    import subprocess
    import sys

    if not _gui_installed():
        console.print("[red]Databroom GUI is not installed.[/red]")
        console.print('Install it with: [bold]pip install "databroom\\[gui]"[/bold] (or [bold]pip install '
                      'databroom-gui[/bold])')
        raise typer.Exit(1)
    command = [sys.executable, "-m", "databroom_gui"]
    if port is not None:
        command += ["--port", str(port)]
    if no_browser:
        command.append("--no-browser")
    try:
        code = subprocess.run(command).returncode
    except KeyboardInterrupt:
        code = 0
    raise typer.Exit(code)


if __name__ == "__main__":
    # For direct testing
    list_operations()
