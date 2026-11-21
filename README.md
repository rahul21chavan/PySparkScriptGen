# PySparkScriptGen — SAS-to-PySpark Converter

A Gemini-assisted code-conversion project intended to translate multiple SAS script blocks into PySpark code and save the generated output as Python files.

## Project workflow

1. Provide a file containing SAS code.
2. Process multiple SAS script blocks.
3. Request PySpark translations from the Gemini API.
4. Save generated code into a Python output file.

This workflow reflects the original repository description; validate each stage against the current implementation before using it for real migration work.

## Technology

- Python 3.x
- Google Generative AI SDK
- python-dotenv
- pathlib (Python standard library)

## Setup

1. Create and activate a Python virtual environment.
2. Install the dependencies used by the project:

   ```bash
   pip install google-generativeai python-dotenv
   ```

3. Configure the API key locally:

   ```env
   GOOGLE_API_KEY=replace-with-your-api-key
   ```

4. Keep `.env`, credentials, and confidential SAS source files out of Git.

## Validation and safety

Generated PySpark is a draft, not a guaranteed equivalent of the original SAS program. Before execution:

- Compare business logic, filters, joins, aggregations, and missing-value behavior.
- Validate input and output schemas.
- Test representative edge cases and large datasets.
- Review generated code for unsafe operations and unintended data access.
- Compare outputs against a trusted SAS baseline.

## Current documentation limitation

The repository's original overview describes the converter, but the application source and dependency manifest were not located at the repository root during this review. Confirm the entry point and exact install/run commands from the current source before treating the project as reproducibly runnable.

## Suggested next steps

- Add source code structure and a one-command run guide.
- Include a small SAS input and corresponding reviewed PySpark output.
- Add regression tests for common SAS constructs.
- Record conversion failures and cases requiring manual intervention.
- Measure semantic equivalence, not only whether code generation succeeds.
