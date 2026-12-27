"""Entry point for the Diagnoser agent."""

from diagnoser_agent import DiagnoserAgent

from sre_shared.agents import runner

if __name__ == "__main__":
    runner.run_agent("diagnoser", DiagnoserAgent)
