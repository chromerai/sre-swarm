"""Entry point for the Learner agent."""

from learner_agent import LearnerAgent

from sre_shared.agents import runner

if __name__ == "__main__":
    runner.run_agent("learner", LearnerAgent)
