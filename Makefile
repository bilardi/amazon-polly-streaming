# polly-streaming makefile

PACKAGE_NAME = "polly-streaming"
LIBRARY_NAME = "polly_streaming"

.PHONY: help # print this help list
help:
	grep PHONY Makefile | sed 's/.PHONY: /make /' | grep -v grep

.PHONY: clean # remove packaging files
clean:
	rm -rf build dist *.egg-info; rm -rf */*pyc; rm -rf */*/*pyc; rm -rf */__pycache__

.PHONY: install # install dependencies via uv sync
install:
	uv sync

.PHONY: test # run unit tests
test:
	uv run pytest

.PHONY: lint # run ruff check
lint:
	uv run ruff check --no-fix .

.PHONY: format # run ruff format
format:
	uv run ruff format .

.PHONY: typecheck # run pyright
typecheck:
	uv run pyright

.PHONY: major minor patch # update version, CHANGELOG.md and push with also tags
major:
	$(MAKE) release PART=major

minor:
	$(MAKE) release PART=minor

patch:
	$(MAKE) release PART=patch

release:
	uv run bump-my-version bump $(PART)
	$(MAKE) changelog
	git tag -f v$$(uv run python -c "from polly_streaming import __version__; print(__version__)")
	# git push && git push --tags --force

.PHONY: changelog # update CHANGELOG.md and amend it on the commit
changelog:
	uv run git-cliff --config pyproject.toml --output CHANGELOG.md
	sed -i 's/<!-- [0-9]* -->//g' CHANGELOG.md
	git add CHANGELOG.md
	git commit --amend --no-edit
