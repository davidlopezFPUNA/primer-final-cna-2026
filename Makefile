.PHONY: examen-test examen-e2e

examen-test:
	mkdir -p resultados
	node --test --test-reporter=junit --test-reporter-destination=resultados/junit-unit.xml notify-svc/test/unit.test.js

examen-e2e:
	./examen/verificar.sh
