import tempfile
import unittest
from pathlib import Path

from verify import image_file


class ImageAnchors(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.image = Path(tmp.name)
        binary = self.image / 'usr/bin'
        binary.mkdir(parents=True)
        alternatives = self.image / 'etc/alternatives'
        alternatives.mkdir(parents=True)
        (binary / 'ld').symlink_to('/etc/alternatives/ld')
        (alternatives / 'ld').symlink_to('/usr/bin/ld.bfd')
        self.linker = binary / 'ld.bfd'
        self.linker.write_bytes(b'test image linker')

    def test_absolute_alternatives_chain(self):
        self.assertEqual(image_file(self.image, 'usr/bin/ld').read_bytes(), b'test image linker')

    def test_directory_link_and_relative_parent_at_image_root(self):
        (self.image / 'alias').symlink_to('../../usr')
        self.assertEqual(image_file(self.image, 'alias/bin/ld'), self.linker)

    def test_missing_image_target_does_not_fall_back_to_installed_host_linker(self):
        self.linker.unlink()
        with self.assertRaises(FileNotFoundError):
            image_file(self.image, 'usr/bin/ld')

    def test_reject_cycle(self):
        (self.image / 'loop').symlink_to('/loop')
        with self.assertRaisesRegex(ValueError, 'Too many symlinks'):
            image_file(self.image, 'loop')

    def test_reject_non_relative_anchor(self):
        for path in ('../usr/bin/ld', '/usr/bin/ld', '.'):
            with self.subTest(path=path), self.assertRaises(ValueError):
                image_file(self.image, path)


if __name__ == '__main__':
    unittest.main()
