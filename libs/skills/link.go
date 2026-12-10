package skills

import (
	"fmt"
	"path"
	"slices"
	"strings"
)

// ResolveFile maps a path that a skill gives for one of its files to the skill
// and the file that hold it, so links in a skill can be followed as written.
// Skills link to their own files from the skill root (`references/a.md`), with
// an optional `#anchor`, and to other skills as `../<skill>/<path>` or
// `<skill>/<path>`. A path that is a file of the skill itself always wins over
// a cross-skill reading.
//
// Nothing resolves outside the catalog: the result is always a file the catalog
// lists, and `..` is accepted only as the leading `../` of a cross-skill path.
func ResolveFile(catalog *Catalog, skill, file string) (resolvedSkill, resolvedFile string, err error) {
	own := catalogSkill(catalog, skill)
	if own == nil {
		return "", "", UnknownSkillError(skill)
	}
	if f, ok := listedFile(own, file); ok {
		return skill, f, nil
	}

	// Strip every leading "../": a link in a subfolder file reaches another
	// skill through more than one. What is left must start with a catalog skill.
	rest := file
	for strings.HasPrefix(rest, "../") {
		rest = rest[len("../"):]
	}
	stripped := rest != file
	name, target, hasFile := strings.Cut(rest, "/")
	if other := catalogSkill(catalog, name); other != nil && (hasFile || stripped) {
		if !hasFile || target == "" {
			return "", "", fmt.Errorf("%w: %q is a skill, not a file; give a path inside it", ErrUnknownFile, file)
		}
		if f, ok := listedFile(other, target); ok {
			return name, f, nil
		}
		return "", "", unknownFileError(other, target)
	}
	if stripped && hasFile && SkillNameProblem(name) == "" {
		return "", "", fmt.Errorf("%w; for a folder of skill %q, give its path from the skill root", UnknownSkillError(name), own.Name)
	}
	return "", "", unknownFileError(own, file)
}

// listedFile returns the file of the skill that a path names. A file name may
// itself contain "#", so the exact path is tried before the anchor is cut.
func listedFile(skill *Skill, file string) (string, bool) {
	if slices.Contains(skill.Files, file) {
		return file, true
	}
	file, _, _ = strings.Cut(file, "#")
	return file, slices.Contains(skill.Files, file)
}

func catalogSkill(catalog *Catalog, name string) *Skill {
	i := slices.IndexFunc(catalog.Skills, func(s Skill) bool { return s.Name == name })
	if i < 0 {
		return nil
	}
	return &catalog.Skills[i]
}

// unknownFileError reports a file the skill does not list. When exactly one file
// of the skill has the same base name, it names that file, as for `b.md`
// given where the skill has `references/b.md`.
func unknownFileError(skill *Skill, file string) error {
	base, _, _ := strings.Cut(path.Base(file), "#")
	var matches []string
	for _, f := range skill.Files {
		if path.Base(f) == base {
			matches = append(matches, f)
		}
	}
	if len(matches) == 1 {
		return fmt.Errorf("%w: %q in skill %q; did you mean %q?", ErrUnknownFile, file, skill.Name, matches[0])
	}
	return fmt.Errorf("%w: %q in skill %q", ErrUnknownFile, file, skill.Name)
}
