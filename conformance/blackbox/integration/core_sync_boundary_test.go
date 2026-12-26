package integration

import (
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

var coreSyncEntrypoints = []string{"serveConnect", "servePush", "servePull", "serveRebuild"}

// The audit loads and traverses adapter packages under this import prefix.
const adapterInternalImportPrefix = "github.com/trainstar/synchro/api/go/internal/"

var allowedCoreHTTPSelectors = map[string]bool{
	"Header":                    true,
	"MethodHead":                true,
	"MethodPost":                true,
	"NoBody":                    true,
	"Request":                   true,
	"ResponseWriter":            true,
	"StatusBadRequest":          true,
	"StatusConflict":            true,
	"StatusInternalServerError": true,
	"StatusMethodNotAllowed":    true,
	"StatusOK":                  true,
	"StatusServiceUnavailable":  true,
	"StatusTooManyRequests":     true,
	"StatusUnauthorized":        true,
	"StatusUnprocessableEntity": true,
	"StatusUpgradeRequired":     true,
}

var allowedCoreSQLSelectors = map[string]bool{
	"DB":          true,
	"ErrConnDone": true,
	"ErrNoRows":   true,
	"ErrTxDone":   true,
}

var outboundMethodNames = map[string]bool{
	"Call":        true,
	"Dial":        true,
	"DialContext": true,
	"Do":          true,
	"Get":         true,
	"Head":        true,
	"Invoke":      true,
	"NewStream":   true,
	"Post":        true,
	"PostForm":    true,
	"RoundTrip":   true,
}

type coreSyncDeclaration struct {
	name       string
	sourceName string
	node       ast.Node
	imports    map[string]string
	dotImports []string
}

func TestCoreSyncBoundaryAudit(t *testing.T) {
	sources := loadCoreSyncSources(t)
	if err := auditCoreSyncBoundary(sources); err != nil {
		t.Fatalf("core sync dependency audit: %v", err)
	}

	for _, entrypoint := range coreSyncEntrypoints {
		t.Run("rejects outbound HTTP in "+entrypoint, func(t *testing.T) {
			mutated := maps.Clone(sources)
			signature := "func (h *Handler) " + entrypoint + "(w http.ResponseWriter, r *http.Request) {\n"
			injected := signature + "\tcoreSyncBoundaryOutboundHTTP()\n"
			handlers := mutated["api/go/handlers.go"]
			if strings.Count(string(handlers), signature) != 1 {
				t.Fatal("core entrypoint source signature changed")
			}
			handlers = []byte(strings.Replace(string(handlers), signature, injected, 1))
			handlers = append(handlers, []byte(`
func coreSyncBoundaryOutboundHTTP() {
	_, _ = http.Get("http://127.0.0.1")
}
`)...)
			mutated["api/go/handlers.go"] = handlers
			err := auditCoreSyncBoundary(mutated)
			if err == nil || !strings.Contains(err.Error(), "net/http.Get") {
				t.Fatalf("outbound HTTP negative control passed: %v", err)
			}
		})
	}

	for _, method := range []string{"Get", "Do"} {
		t.Run("rejects outbound receiver method "+method, func(t *testing.T) {
			mutated := maps.Clone(sources)
			const signature = "func (h *Handler) serveRebuild(w http.ResponseWriter, r *http.Request) {\n"
			handlers := string(mutated["api/go/handlers.go"])
			call := "var upstream interface{ " + method + "() }\nupstream." + method + "()\n"
			mutated["api/go/handlers.go"] = []byte(strings.Replace(handlers, signature, signature+call, 1))
			if err := auditCoreSyncBoundary(mutated); err == nil || !strings.Contains(err.Error(), "outbound method "+method) {
				t.Fatalf("outbound method negative control passed: %v", err)
			}
		})
	}

	for _, signature := range []string{
		"func CanonicalizeTokensAndCheckMember(document []byte, name string) ([]byte, bool, error) {\n",
		"func CanonicalizeObject(raw []byte) ([]byte, error) {\n",
	} {
		t.Run("rejects outbound HTTP in "+strings.Split(signature, "(")[0], func(t *testing.T) {
			mutated := maps.Clone(sources)
			const name = "api/go/internal/jsonnumber/number.go"
			number, ok := mutated[name]
			if !ok || strings.Count(string(number), signature) != 1 {
				t.Fatalf("core sync audit did not load the canonicalization source in %s", name)
			}
			number = []byte(strings.Replace(string(number), "import (\n", "import (\n\t\"net/http\"\n", 1))
			number = []byte(strings.Replace(string(number), signature, signature+"\t_, _ = http.Get(\"http://127.0.0.1\")\n", 1))
			mutated[name] = number
			err := auditCoreSyncBoundary(mutated)
			if err == nil || !strings.Contains(err.Error(), "net/http.Get") {
				t.Fatalf("internal package outbound HTTP negative control passed: %v", err)
			}
		})
	}

	for _, control := range []struct {
		name  string
		field string
	}{
		{"unapproved callback", "otherCallback func(context.Context, *sql.Tx) error"},
		{"changed preparation signature", "preparePush func(context.Context, *sql.DB) error"},
	} {
		t.Run("rejects "+control.name, func(t *testing.T) {
			mutated := maps.Clone(sources)
			field := regexp.MustCompile(`preparePush\s+func\(context\.Context, \*sql\.Tx\) error`)
			source := string(mutated["api/go/synchro.go"])
			if len(field.FindAllStringIndex(source, -1)) != 1 {
				t.Fatal("Handler preparation field changed")
			}
			mutated["api/go/synchro.go"] = []byte(field.ReplaceAllLiteralString(source, control.field))
			err := auditCoreSyncBoundary(mutated)
			if err == nil || !strings.Contains(err.Error(), "function-typed dependency") {
				t.Fatalf("callback negative control passed: %v", err)
			}
		})
	}

	t.Run("rejects an additional transaction dependency", func(t *testing.T) {
		mutated := maps.Clone(sources)
		source := string(mutated["api/go/synchro.go"])
		mutated["api/go/synchro.go"] = []byte(strings.Replace(source, "type Handler struct {", "type Handler struct {\nadditionalTx *sql.Tx", 1))
		err := auditCoreSyncBoundary(mutated)
		if err == nil || !strings.Contains(err.Error(), "database/sql.Tx") {
			t.Fatalf("additional transaction negative control passed: %v", err)
		}
	})

	for _, entrypoint := range []string{"serveConnect", "servePull", "serveRebuild"} {
		for _, call := range []string{
			"_ = h.preparePush(r.Context(), nil)",
			"prepare := h.preparePush; _ = prepare(r.Context(), nil)",
			"_ = (h.preparePush)(r.Context(), nil)",
			"_ = h.cfg.PreparePush(r.Context(), nil)",
		} {
			t.Run("rejects preparation in "+entrypoint, func(t *testing.T) {
				mutated := maps.Clone(sources)
				signature := "func (h *Handler) " + entrypoint + "(w http.ResponseWriter, r *http.Request) {\n"
				source := string(mutated["api/go/handlers.go"])
				if strings.Count(source, signature) != 1 {
					t.Fatal("core entrypoint source signature changed")
				}
				mutated["api/go/handlers.go"] = []byte(strings.Replace(source, signature, signature+call+"\n", 1))
				err := auditCoreSyncBoundary(mutated)
				if err == nil || !strings.Contains(err.Error(), "push preparation outside servePush") {
					t.Fatalf("preparation entrypoint negative control passed: %v", err)
				}
			})
		}
	}
}

func assertCoreSyncBoundary(t *testing.T) {
	t.Helper()
	if err := auditCoreSyncBoundary(loadCoreSyncSources(t)); err != nil {
		t.Fatalf("SYNC-PERFORMANCE-001 core sync dependency audit: %v", err)
	}
}

func loadCoreSyncSources(t *testing.T) map[string][]byte {
	t.Helper()
	_, currentFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve core sync audit source path")
	}
	root := filepath.Clean(filepath.Join(filepath.Dir(currentFile), "..", "..", ".."))
	apiDir := filepath.Join(root, "api", "go")
	entries, err := os.ReadDir(apiDir)
	if err != nil {
		t.Fatalf("read adapter source directory: %v", err)
	}
	sources := make(map[string][]byte)
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		name := path.Join("api/go", entry.Name())
		data, err := os.ReadFile(filepath.Join(apiDir, entry.Name()))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		sources[name] = data
		if err := loadAdapterInternalImports(root, name, data, sources); err != nil {
			t.Fatal(err)
		}
	}
	return sources
}

// loadAdapterInternalImports adds the production sources of each adapter
// internal package that source imports. Their declarations join the audit.
func loadAdapterInternalImports(root, name string, source []byte, sources map[string][]byte) error {
	file, err := parser.ParseFile(token.NewFileSet(), name, source, parser.ImportsOnly)
	if err != nil {
		return fmt.Errorf("parse %s imports: %w", name, err)
	}
	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		if err != nil || !strings.HasPrefix(importPath, adapterInternalImportPrefix) {
			continue
		}
		relative := path.Join("api/go/internal", strings.TrimPrefix(importPath, adapterInternalImportPrefix))
		entries, err := os.ReadDir(filepath.Join(root, filepath.FromSlash(relative)))
		if err != nil {
			return fmt.Errorf("read adapter internal package %s: %w", relative, err)
		}
		for _, entry := range entries {
			packageSource := path.Join(relative, entry.Name())
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
				continue
			}
			if _, loaded := sources[packageSource]; loaded {
				continue
			}
			data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(packageSource)))
			if err != nil {
				return fmt.Errorf("read %s: %w", packageSource, err)
			}
			sources[packageSource] = data
			if err := loadAdapterInternalImports(root, packageSource, data, sources); err != nil {
				return err
			}
		}
	}
	return nil
}

func auditCoreSyncBoundary(sources map[string][]byte) error {
	fileSet := token.NewFileSet()
	declarations := make(map[string][]*coreSyncDeclaration)
	for sourceName, data := range sources {
		file, err := parser.ParseFile(fileSet, sourceName, data, 0)
		if err != nil {
			return fmt.Errorf("parse %s: %w", sourceName, err)
		}
		imports, dotImports, err := coreSyncImports(file)
		if err != nil {
			return fmt.Errorf("%s: %w", sourceName, err)
		}
		for _, declaration := range file.Decls {
			switch value := declaration.(type) {
			case *ast.FuncDecl:
				record := &coreSyncDeclaration{
					name: value.Name.Name, sourceName: sourceName, node: value,
					imports: imports, dotImports: dotImports,
				}
				declarations[record.name] = append(declarations[record.name], record)
			case *ast.GenDecl:
				for _, spec := range value.Specs {
					var names []*ast.Ident
					switch value := spec.(type) {
					case *ast.TypeSpec:
						names = []*ast.Ident{value.Name}
					case *ast.ValueSpec:
						names = value.Names
					}
					for _, name := range names {
						record := &coreSyncDeclaration{
							name: name.Name, sourceName: sourceName, node: spec,
							imports: imports, dotImports: dotImports,
						}
						declarations[record.name] = append(declarations[record.name], record)
					}
				}
			}
		}
	}

	queue := make([]*coreSyncDeclaration, 0, len(coreSyncEntrypoints))
	for _, entrypoint := range coreSyncEntrypoints {
		candidates := declarations[entrypoint]
		if len(candidates) != 1 {
			return fmt.Errorf("core entrypoint %s has %d declarations", entrypoint, len(candidates))
		}
		queue = append(queue, candidates[0])
	}
	visited := make(map[*coreSyncDeclaration]bool)
	for len(queue) > 0 {
		declaration := queue[0]
		queue = queue[1:]
		if visited[declaration] {
			continue
		}
		visited[declaration] = true
		if len(declaration.dotImports) != 0 {
			return fmt.Errorf("%s declaration %s uses dot imports", declaration.sourceName, declaration.name)
		}
		if err := auditCoreSyncDeclaration(fileSet, declaration, declarations, &queue); err != nil {
			return err
		}
	}
	return nil
}

func coreSyncImports(file *ast.File) (map[string]string, []string, error) {
	imports := make(map[string]string)
	var dotImports []string
	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid import path %s", spec.Path.Value)
		}
		name := path.Base(importPath)
		if spec.Name != nil {
			name = spec.Name.Name
		}
		if name == "." {
			dotImports = append(dotImports, importPath)
		} else if name != "_" {
			imports[name] = importPath
		}
	}
	return imports, dotImports, nil
}

func auditCoreSyncDeclaration(
	fileSet *token.FileSet,
	declaration *coreSyncDeclaration,
	declarations map[string][]*coreSyncDeclaration,
	queue *[]*coreSyncDeclaration,
) error {
	var violation error
	var preparationField, resolverField *ast.Field
	if typeSpec, ok := declaration.node.(*ast.TypeSpec); ok {
		ast.Inspect(typeSpec.Type, func(node ast.Node) bool {
			// Route setup owns Config. Core requests cannot access its callbacks.
			if field, ok := node.(*ast.Field); ok && declaration.sourceName == "api/go/synchro.go" &&
				typeSpec.Name.Name == "Config" && len(field.Names) == 1 && field.Names[0].Name == "UserIDResolver" {
				if name, ok := field.Type.(*ast.Ident); ok && name.Name == "UserIDResolver" {
					resolverField = field
					return false
				}
			}
			// The approved host policy prepares transaction-local context before canonical SQL execution.
			if field, ok := node.(*ast.Field); ok && declaration.sourceName == "api/go/synchro.go" &&
				len(field.Names) == 1 && ((typeSpec.Name.Name == "Handler" && field.Names[0].Name == "preparePush") ||
				(typeSpec.Name.Name == "Config" && field.Names[0].Name == "PreparePush")) &&
				declaration.imports["context"] == "context" && declaration.imports["sql"] == "database/sql" {
				var signature strings.Builder
				if err := format.Node(&signature, fileSet, field.Type); err == nil &&
					(signature.String() == "func(context.Context, *sql.Tx) error" ||
						signature.String() == "func(ctx context.Context, tx *sql.Tx) error") {
					preparationField = field
					return false
				}
			}
			if field, ok := node.(*ast.Field); ok && declaration.sourceName == "api/go/synchro.go" &&
				typeSpec.Name.Name == "RequestObserver" && len(field.Names) == 1 && field.Names[0].Name == "ObserveRequest" {
				var signature strings.Builder
				if err := format.Node(&signature, fileSet, field.Type); err == nil &&
					signature.String() == "func(metrics RequestMetrics)" {
					return false
				}
			}
			if _, ok := node.(*ast.FuncType); ok {
				violation = coreSyncViolation(
					fileSet, declaration, node.Pos(),
					"function-typed dependency cannot prove the core boundary",
				)
				return false
			}
			return true
		})
	}
	ast.Inspect(declaration.node, func(node ast.Node) bool {
		if node == nil || violation != nil {
			return false
		}
		if node == preparationField || node == resolverField {
			return false
		}
		if identifier, ok := node.(*ast.Ident); ok {
			*queue = append(*queue, declarations[identifier.Name]...)
		}
		if call, ok := node.(*ast.CallExpr); ok {
			if selector, ok := call.Fun.(*ast.SelectorExpr); ok && outboundMethodNames[selector.Sel.Name] {
				packageName, packageSelector := selector.X.(*ast.Ident)
				if packageSelector && localSyncMethod(declaration, packageName, selector.Sel.Name) {
					return true
				}
				if !packageSelector || packageName.Obj != nil || declaration.imports[packageName.Name] == "" {
					violation = coreSyncViolation(fileSet, declaration, selector.Pos(), "outbound method "+selector.Sel.Name)
					return false
				}
			}
		}
		selector, ok := node.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if selector.Sel.Name == "UserIDResolver" {
			violation = coreSyncViolation(fileSet, declaration, selector.Pos(), "direct configuration callback")
			return false
		}
		if selector.Sel.Name == "PreparePush" || selector.Sel.Name == "preparePush" &&
			(declaration.sourceName != "api/go/handlers.go" || declaration.name != "servePush") {
			violation = coreSyncViolation(fileSet, declaration, selector.Pos(), "push preparation outside servePush")
			return false
		}
		*queue = append(*queue, declarations[selector.Sel.Name]...)
		packageName, ok := selector.X.(*ast.Ident)
		if !ok || packageName.Obj != nil {
			return true
		}
		importPath, ok := declaration.imports[packageName.Name]
		if !ok {
			return true
		}
		if reason := forbiddenCorePackageSelector(importPath, selector.Sel.Name); reason != "" {
			violation = coreSyncViolation(fileSet, declaration, selector.Pos(), reason)
			return false
		}
		return true
	})
	return violation
}

// Distinguish sync.Pool.Get and sync.Once.Do from outbound client methods
// only when the receiver declaration in this file proves its concrete type.
func localSyncMethod(declaration *coreSyncDeclaration, receiver *ast.Ident, method string) bool {
	if receiver.Obj == nil {
		return false
	}
	spec, ok := receiver.Obj.Decl.(*ast.ValueSpec)
	if !ok || len(spec.Names) != 1 {
		return false
	}
	typ := spec.Type
	if typ == nil && len(spec.Values) == 1 {
		if literal, ok := spec.Values[0].(*ast.CompositeLit); ok {
			typ = literal.Type
		}
	}
	selector, ok := typ.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	pkg, ok := selector.X.(*ast.Ident)
	return ok && pkg.Obj == nil && declaration.imports[pkg.Name] == "sync" &&
		(method == "Get" && selector.Sel.Name == "Pool" || method == "Do" && selector.Sel.Name == "Once")
}

func forbiddenCorePackageSelector(importPath, selector string) string {
	if importPath == "database/sql" {
		if allowedCoreSQLSelectors[selector] {
			return ""
		}
		return "forbidden additional database capability database/sql." + selector
	}
	if importPath == "database/sql/driver" {
		if selector == "ErrBadConn" {
			return ""
		}
		return "forbidden additional database capability database/sql/driver." + selector
	}
	if importPath == "net/http" {
		if allowedCoreHTTPSelectors[selector] {
			return ""
		}
		return "forbidden outbound dependency net/http." + selector
	}
	if importPath == "net" {
		if selector == "Error" {
			return ""
		}
		return "forbidden network dependency net." + selector
	}
	if strings.HasPrefix(importPath, "net/") || importPath == "crypto/tls" ||
		importPath == "os/exec" || importPath == "syscall" {
		return "forbidden network-capable dependency " + importPath + "." + selector
	}
	if strings.HasPrefix(importPath, adapterInternalImportPrefix) {
		return ""
	}
	if strings.Contains(strings.Split(importPath, "/")[0], ".") {
		return "forbidden external dependency " + importPath + "." + selector
	}
	return ""
}

func coreSyncViolation(
	fileSet *token.FileSet,
	declaration *coreSyncDeclaration,
	position token.Pos,
	reason string,
) error {
	location := fileSet.Position(position)
	return fmt.Errorf("%s:%d declaration %s: %s", declaration.sourceName, location.Line, declaration.name, reason)
}
