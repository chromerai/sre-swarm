"""Entry point for the Remediator agent."""

from remediator_agent import RemediatorAgent

from sre_shared.agents import runner

if __name__ == "__main__":
    runner.run_agent("remediator", RemediatorAgent)
